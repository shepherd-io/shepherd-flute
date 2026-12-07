"""表情回应（设计 §七）验收测试

覆盖卡片验收标准里的可自动断言部分：

1. 人手动加 / 取消：`POST|DELETE /api/v1/messages/{msg_id}/reactions`，
   payload 的 `reactions` 聚合带 `count` / `mine` / `system`
2. **落库**：同一条消息再读一次（相当于刷新页面）表情仍在
3. 自动回执（system 👀）：人→智能体的消息 `delivery_status` 由 pending 变
   delivered 时插 `uid='system'`；智能体回复（同会话、agent 发言、seq 更大）
   之后自动撤掉
4. TTL 兜底：超过 10 分钟仍挂着的 system 表情在读路径上被清掉
5. **A2A 门禁**：两个 agent 的会话——加表情被拒（403），
   `events.db` 里没有任何 `kind='reaction'` 事件、`message_reactions` 也没有行

人 / agent 的身份由测试扮演内核签发（`accounts.create_human_account` +
`issue_device_key`，agent 走真实注册接口），全部读写走真实 HTTP。
"""

import os
import sqlite3
import sys
import urllib.parse
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts  # noqa: E402
import reactions  # noqa: E402

#: 回执表情以服务端实际配置为准（默认可由 FLUTE_RECEIPT_EMOJI 覆盖）
SYSTEM_EMOJI = reactions.SYSTEM_EMOJI


def _new_msg_id() -> str:
    return "RXN" + uuid.uuid4().hex.upper()[:22]


# ══════════════════════════════════════════════════════════════════
#  身份与工具
# ══════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def cast(flute, admin_token):
    """一个人 + 两个 agent（人→agent 验证回执，agent→agent 验证 A2A 门禁）。"""
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        account = accounts.create_human_account(
            handle="rx-amy", display_name="表情阿米", conn=conn)
        human = {"uid": account["uid"], "handle": "rx-amy",
                 "key": accounts.issue_device_key(account["uid"], label="test", conn=conn)}
    finally:
        conn.close()

    agents = {}
    for handle, display in (("rx-agent-x", "表情甲"), ("rx-agent-y", "表情乙")):
        status, body = client.post(
            "/agents", {"handle": handle, "display_name": display, "framework": "test"},
            token=admin_token)
        assert status in (201, 409), (status, body)
        if status == 409:                       # 同 session 重跑：复用既有身份
            status, body = client.post(
                "/agents", {"legacy_id": handle, "handle": handle,
                            "display_name": display},
                token=admin_token)
            assert status == 201, (status, body)
        agents[handle] = {"uid": body["uid"], "handle": handle,
                          "key": body["agent_key"], "display_name": display}
    return {"client": client, "db_path": db_path, "human": human, "agents": agents}


def _send(cast, who, to, content, *, conversation_id=None, msg_type="chat"):
    body = {"to": to, "content": content, "msg_id": _new_msg_id(),
            "msg_type": msg_type}
    if conversation_id:
        body["conversation_id"] = conversation_id
    return cast["client"].post("/messages", body, token=who["key"])


def _messages(cast, who, conv, *, limit=50):
    status, page = cast["client"].get(
        f"/conversations/{conv}/messages?limit={limit}", token=who["key"])
    assert status == 200, page
    return page


def _reactions_of(cast, who, conv, msg_id):
    page = _messages(cast, who, conv)
    for m in page["messages"]:
        if m["msg_id"] == msg_id:
            return m["reactions"]
    raise AssertionError(f"{msg_id} 不在会话 {conv} 的消息里")


def _reaction_url(msg_ref, emoji=None):
    base = f"/messages/{urllib.parse.quote(str(msg_ref), safe='')}/reactions"
    if emoji is None:
        return base
    return f"{base}/{urllib.parse.quote(emoji, safe='')}"


def _events(cast, who, conv):
    status, page = cast["client"].get(
        f"/conversations/{conv}/events?after_id=0&limit=500", token=who["key"])
    assert status == 200, page
    return page["events"]


# ══════════════════════════════════════════════════════════════════
#  1. 手动加 / 取消 + 落库
# ══════════════════════════════════════════════════════════════════

def test_manual_reaction_roundtrip_and_persistence(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["rx-agent-x"]

    status, sent = _send(cast, human, agent["handle"], "这条我要点赞")
    assert status == 201, sent
    conv, msg_id = sent["conversation_id"], sent["msg_id"]

    # 加 👍
    status, body = client.post(_reaction_url(msg_id), {"emoji": "👍"}, token=human["key"])
    assert status == 200, body
    assert body["ok"] is True and body["action"] == "add"
    mine = [r for r in body["reactions"] if r["emoji"] == "👍"]
    assert mine and mine[0]["count"] == 1 and mine[0]["mine"] is True

    # 落库：再读一次（等价于刷新页面）表情还在
    got = _reactions_of(cast, human, conv, msg_id)
    thumbs = [r for r in got if r["emoji"] == "👍"]
    assert thumbs == [{"emoji": "👍", "count": 1, "mine": True, "system": False}], got

    # 重复加：幂等（计数不涨、不重复发事件）
    status, again = client.post(_reaction_url(msg_id), {"emoji": "👍"}, token=human["key"])
    assert status == 200 and again["action"] == "noop", again
    assert [r for r in again["reactions"] if r["emoji"] == "👍"][0]["count"] == 1

    # 取消 → 归零
    status, body = client.delete(_reaction_url(msg_id, "👍"), token=human["key"])
    assert status == 200, body
    assert body["action"] == "remove"
    assert not [r for r in body["reactions"] if r["emoji"] == "👍"], body
    assert not [r for r in _reactions_of(cast, human, conv, msg_id) if r["emoji"] == "👍"]

    # 事件账本：一次 add、一次 remove，且 kind=reaction 的 payload 是设计形状
    reactions = [e for e in _events(cast, human, conv) if e["kind"] == "reaction"]
    assert [e["payload"]["action"] for e in reactions] == ["add", "remove"], reactions
    assert reactions[0]["payload"]["emoji"] == "👍"
    assert reactions[0]["payload"]["source"] == "user"
    assert reactions[0]["payload"]["msg_id"] == msg_id


def test_reaction_rejects_unknown_emoji_and_non_participant(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["rx-agent-x"]
    other = cast["agents"]["rx-agent-y"]

    status, sent = _send(cast, human, agent["handle"], "白名单外的表情")
    assert status == 201, sent
    msg_id = sent["msg_id"]

    status, body = client.post(_reaction_url(msg_id), {"emoji": "🐑"}, token=human["key"])
    assert status == 400, body
    assert body.get("upstream_code", body.get("code")) in (None, "invalid_emoji")

    # 非参与者（另一个 agent 不在这个会话里）⇒ 404，不区分「无权」与「不存在」
    status, body = client.post(_reaction_url(msg_id), {"emoji": "👍"}, token=other["key"])
    assert status == 404, body


# ══════════════════════════════════════════════════════════════════
#  2. 自动回执（system 👀）的加与撤
# ══════════════════════════════════════════════════════════════════

def test_receipt_reaction_follows_delivery_then_disappears_on_reply(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["rx-agent-x"]

    status, sent = _send(cast, human, agent["handle"], "你收到了吗")
    assert status == 201, sent
    conv, msg_id = sent["conversation_id"], sent["msg_id"]

    # 还没送达 ⇒ 没有回执
    assert _reactions_of(cast, human, conv, msg_id) == []

    # 智能体拉取 ⇒ 服务端把 pending 变 delivered ⇒ 插 system 👀
    _messages(cast, agent, conv)
    got = _reactions_of(cast, human, conv, msg_id)
    receipt = [r for r in got if r["emoji"] == SYSTEM_EMOJI]
    assert receipt, got
    assert receipt[0]["count"] == 1
    assert receipt[0]["mine"] is False          # 不是我加的
    assert receipt[0]["system"] is True         # 是服务端回执

    # 智能体正式回复（同会话、agent 发言、seq 更大）⇒ 👀 消失
    status, reply = _send(cast, agent, human["handle"], "收到了", conversation_id=conv,
                          msg_type="chat")
    assert status in (200, 201), reply
    assert not [r for r in _reactions_of(cast, human, conv, msg_id)
                if r["emoji"] == SYSTEM_EMOJI]

    payloads = [(e["payload"]["emoji"], e["payload"]["action"])
                for e in _events(cast, human, conv) if e["kind"] == "reaction"]
    assert (SYSTEM_EMOJI, "add") in payloads and (SYSTEM_EMOJI, "remove") in payloads, payloads


def test_receipt_reaction_ttl_is_pruned(cast):
    """智能体不回复：10 分钟兜底（测试里把 created_at 往前挪 20 分钟）。"""
    human = cast["human"]
    agent = cast["agents"]["rx-agent-x"]

    status, sent = _send(cast, human, agent["handle"], "他不回复我")
    assert status == 201, sent
    conv, msg_id = sent["conversation_id"], sent["msg_id"]
    _messages(cast, agent, conv)
    assert [r for r in _reactions_of(cast, human, conv, msg_id)
            if r["emoji"] == SYSTEM_EMOJI], "回执没插上"

    conn = sqlite3.connect(cast["db_path"])
    try:
        conn.execute(
            "UPDATE message_reactions SET created_at = datetime('now','localtime','-20 minutes')"
            " WHERE source = 'system'")
        conn.commit()
    finally:
        conn.close()

    # 读路径顺手清理 ⇒ 刷新页面看到的就是真源状态
    assert not [r for r in _reactions_of(cast, human, conv, msg_id)
                if r["emoji"] == SYSTEM_EMOJI]


# ══════════════════════════════════════════════════════════════════
#  3. A2A 门禁：agent ↔ agent 不写、不推
# ══════════════════════════════════════════════════════════════════

def test_a2a_conversation_writes_no_reaction_at_all(cast):
    client = cast["client"]
    ax = cast["agents"]["rx-agent-x"]
    ay = cast["agents"]["rx-agent-y"]

    status, sent = _send(cast, ax, ay["handle"], "A2A 通知")
    assert status == 201, sent
    conv, msg_id = sent["conversation_id"], sent["msg_id"]

    # 两个 agent 都试一次：一律拒绝
    for who in (ax, ay):
        status, body = client.post(_reaction_url(msg_id), {"emoji": "👍"}, token=who["key"])
        assert status == 403, (who["handle"], status, body)
        assert body.get("upstream_code", body.get("code")) == "a2a_not_supported", body

    # 只写事件表？—— A2A 连事件都不许写
    events = _events(cast, ax, conv)
    assert [e for e in events if e["kind"] == "reaction"] == []

    # 库里也没有任何表情行（别人的会话更不该被写脏）
    conn = sqlite3.connect(cast["db_path"])
    try:
        rows = conn.execute(
            "SELECT r.msg_id, r.uid, r.emoji FROM message_reactions r"
            " JOIN flute_messages m ON m.id = r.msg_id"
            " WHERE m.unified_conv_id = ?", (conv,)).fetchall()
    finally:
        conn.close()
    assert rows == [], rows
