"""统一收发接口（P1）验收测试

覆盖统一收发（P1）的验收项：

1. 人-人 / 人-agent / agent-agent 三条链路用**同一个** `POST /api/v1/messages` 跑通
2. 同 msg_id 重发：库里 1 条，两次都返回同一 msg_id / seq（200 而非 201）
3. 非参与者读 / 写 / 回执全部 404
4. body 里伪造 sender 无效（以凭据为准）
5. `reply/feedback/deliver` 缺 `meta.reply_to` ⇒ 400
6. 增量读（after_seq）与回执（delivered/read）落到账号级
7. 旧接口 `/messages/to` smoke 与改前一致（响应字段不变，仍进统一模型）

测试全部走真实 HTTP（conftest 的隔离实例）：统一收发是**服务端契约**，绕开 HTTP
直接调函数等于只测自己写的 if。人的账号 / device_key 由内核签发（design §2），
这里用 `accounts.create_human_account` / `issue_device_key` 扮演内核。
"""

import json
import os
import sqlite3
import sys
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts          # noqa: E402
import identity          # noqa: E402
import unified_messages as umsg   # noqa: E402


def _new_msg_id() -> str:
    return "MSG" + uuid.uuid4().hex.upper()[:22]


# ══════════════════════════════════════════════════════════════════
#  身份 fixture：两个人 + 两个 agent（session 级，账号不随用例清空）
# ══════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def identities(flute, admin_token):
    """建 3 个人（humans）与 2 个 agent（agents），返回 handle/uid/key 表。

    人：直接写 `accounts` + `credentials`（扮演「内核签发 device_key」）。
    agent：走真实注册接口（`POST /api/v1/agents` handle 路径）拿 agent_key。
    """
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    humans = {}
    try:
        for handle, display in (("p1-amy", "P1 阿米"), ("p1-ben", "P1 本"),
                                ("p1-cid", "P1 希德")):
            account = accounts.create_human_account(
                handle=handle, display_name=display, conn=conn)
            key = accounts.issue_device_key(account["uid"], label="test", conn=conn)
            humans[handle] = {"uid": account["uid"], "handle": handle, "key": key,
                              "display_name": display}
    finally:
        conn.close()

    agents = {}
    for handle, display in (("p1-agent-x", "P1 甲"), ("p1-agent-y", "P1 乙")):
        status, body = client.post(
            "/agents", {"handle": handle, "display_name": display,
                        "framework": "test"}, token=admin_token)
        assert status in (201, 409), (status, body)
        if status == 409:                      # 同 session 重跑：复用既有身份
            status, body = client.post(
                "/agents", {"legacy_id": handle, "handle": handle,
                            "display_name": display}, token=admin_token)
            assert status == 201, (status, body)
        agents[handle] = {"uid": body["uid"], "handle": handle,
                          "key": body["agent_key"], "display_name": display}
    return {"humans": humans, "agents": agents}


def _human(identities, handle):
    return identities["humans"][handle]


def _agent(identities, handle):
    return identities["agents"][handle]


def _send(client, who, to, content, *, msg_type="chat", msg_id=None, meta=None,
          conversation_id=None, extra=None):
    body = {"to": to, "content": content, "msg_id": msg_id or _new_msg_id(),
            "msg_type": msg_type}
    if meta is not None:
        body["meta"] = meta
    if conversation_id:
        body["conversation_id"] = conversation_id
    if extra:
        body.update(extra)
    return client.post("/messages", body, token=who["key"])


# ══════════════════════════════════════════════════════════════════
#  1. 三条链路同一个接口
# ══════════════════════════════════════════════════════════════════

def test_three_links_use_the_same_endpoint(client, db, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    ax, ay = _agent(identities, "p1-agent-x"), _agent(identities, "p1-agent-y")

    # 人 → 人
    st, h2h = _send(client, amy, ben["handle"], "人给人")
    assert st == 201, h2h
    assert h2h["seq"] == 1 and h2h["status"] == "stored"
    assert h2h["conversation_id"].startswith("cv_")
    assert h2h["resolved_target"] == ben["uid"]

    # 人 → agent
    st, h2a = _send(client, amy, ax["handle"], "人找 agent")
    assert st == 201, h2a
    assert h2a["conversation_id"] != h2h["conversation_id"]
    assert h2a["seq"] == 1

    # agent → agent
    st, a2a = _send(client, ax, ay["handle"], "agent 找 agent",
                    msg_type="request", meta={"story_id": "S-1"})
    assert st == 201, a2a
    assert a2a["conversation_id"] != h2a["conversation_id"]
    assert a2a["seq"] == 1

    # 三条消息都在同一张表、同一套统一模型列上
    rows = db.execute(
        "SELECT msg_id, unified_conv_id, seq, sender_uid, target_uid"
        " FROM flute_messages WHERE msg_id IS NOT NULL ORDER BY id").fetchall()
    assert len(rows) == 3
    assert {r["unified_conv_id"] for r in rows} == {
        h2h["conversation_id"], h2a["conversation_id"], a2a["conversation_id"]}
    assert [r["seq"] for r in rows] == [1, 1, 1]
    assert rows[0]["sender_uid"] == amy["uid"] and rows[0]["target_uid"] == ben["uid"]
    assert rows[2]["sender_uid"] == ax["uid"] and rows[2]["target_uid"] == ay["uid"]
    # 会话按参与者对唯一
    convs = db.execute("SELECT COUNT(*) AS n FROM conversations").fetchone()["n"]
    assert convs == 3


def test_conversation_seq_is_monotonic_and_shared_by_both_sides(client, db, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, first = _send(client, amy, ben["handle"], "第一条")
    assert st == 201
    # 对端回信：同一会话，seq 追加（不新建会话）
    st, reply = _send(client, ben, amy["handle"], "回一条", conversation_id=first["conversation_id"])
    assert st == 201, reply
    assert reply["conversation_id"] == first["conversation_id"]
    assert reply["seq"] == 2

    st, msgs = client.get(f"/conversations/{first['conversation_id']}/messages",
                          token=amy["key"])
    assert st == 200, msgs
    assert [m["seq"] for m in msgs["messages"]] == [1, 2]
    assert msgs["last_seq"] == 2
    assert msgs["messages"][1]["sender_uid"] == ben["uid"]


# ══════════════════════════════════════════════════════════════════
#  2. 幂等：同 msg_id 只落一条
# ══════════════════════════════════════════════════════════════════

def test_same_msg_id_is_stored_once_and_returns_the_same_row(client, db, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    msg_id = _new_msg_id()

    st1, first = _send(client, amy, ben["handle"], "只此一条", msg_id=msg_id)
    st2, again = _send(client, amy, ben["handle"], "只此一条", msg_id=msg_id)

    assert st1 == 201 and st2 == 200, (st1, st2, first, again)
    assert again["duplicate"] is True and first["duplicate"] is False
    assert again["msg_id"] == first["msg_id"] == msg_id
    assert again["seq"] == first["seq"]
    assert again["conversation_id"] == first["conversation_id"]

    rows = db.execute("SELECT id, seq FROM flute_messages WHERE msg_id = ?",
                      (msg_id,)).fetchall()
    assert len(rows) == 1, "同 msg_id 重发不许多落一行"
    # 会话里也只有这一条（幂等没有偷偷推进 last_seq）
    assert db.execute("SELECT last_seq FROM conversations WHERE conversation_id = ?",
                      (first["conversation_id"],)).fetchone()["last_seq"] == 1


def test_duplicate_msg_id_from_another_sender_is_rejected(client, identities):
    amy, ben, cid = (_human(identities, "p1-amy"),
                     _human(identities, "p1-ben"),
                     _human(identities, "p1-cid"))
    msg_id = _new_msg_id()
    st, _ = _send(client, amy, ben["handle"], "甲的 msg_id", msg_id=msg_id)
    assert st == 201
    # 另一个发送方复用同一个 msg_id ⇒ 409（幂等键不能被别人抢占）
    st, body = _send(client, cid, ben["handle"], "乙想抢这个 id", msg_id=msg_id)
    assert st == 409, body
    assert body["code"] == "msg_id_conflict"


# ══════════════════════════════════════════════════════════════════
#  3. 越权：非参与者读 / 写 / 回执全部 404
# ══════════════════════════════════════════════════════════════════

def test_non_participant_read_write_receipt_are_all_404(client, db, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    cid = _human(identities, "p1-cid")          # 局外人

    st, conv = _send(client, amy, ben["handle"], "只有我俩")
    assert st == 201
    conversation_id = conv["conversation_id"]

    # 读会话
    st, body = client.get(f"/conversations/{conversation_id}", token=cid["key"])
    assert st == 404, body
    # 读消息
    st, body = client.get(f"/conversations/{conversation_id}/messages", token=cid["key"])
    assert st == 404, body
    # 回执
    st, body = client.post(f"/conversations/{conversation_id}/receipts",
                           {"seq": 1, "state": "read"}, token=cid["key"])
    assert st == 404, body
    # 往别人的会话里写
    st, body = _send(client, cid, ben["handle"], "插一句",
                     conversation_id=conversation_id)
    assert st == 404, body
    # 库里没有因越权多出任何一行
    assert db.execute(
        "SELECT COUNT(*) AS n FROM flute_messages WHERE unified_conv_id = ?",
        (conversation_id,)).fetchone()["n"] == 1


def test_conversation_id_must_match_the_recipient(client, identities):
    amy, ben, cid = (_human(identities, "p1-amy"),
                     _human(identities, "p1-ben"),
                     _human(identities, "p1-cid"))
    st, conv = _send(client, amy, ben["handle"], "对 ben 说")
    assert st == 201
    # 我是参与者，但 to 不是这条会话的对端 ⇒ 400（不许借会话把消息塞给第三人）
    st, body = _send(client, amy, cid["handle"], "偷塞给 cid",
                     conversation_id=conv["conversation_id"])
    assert st == 400, body
    assert body["code"] == "conversation_mismatch"


# ══════════════════════════════════════════════════════════════════
#  4. 身份只从凭据来
# ══════════════════════════════════════════════════════════════════

def test_forged_sender_in_body_is_ignored(client, db, identities):
    amy, ben, cid = (_human(identities, "p1-amy"),
                     _human(identities, "p1-ben"),
                     _human(identities, "p1-cid"))
    st, body = _send(client, amy, ben["handle"], "我是阿米",
                     extra={"sender": cid["uid"], "from": cid["handle"],
                            "sender_uid": cid["uid"]})
    assert st == 201, body
    row = db.execute("SELECT sender_uid, sender FROM flute_messages WHERE msg_id = ?",
                     (body["msg_id"],)).fetchone()
    assert row["sender_uid"] == amy["uid"], "sender 只从凭据来（body 里的一律忽略）"
    assert row["sender"] == amy["uid"]
    assert body["sender_uid"] == amy["uid"]


def test_new_endpoint_requires_credentials(client, identities):
    ben = _human(identities, "p1-ben")
    st, body = client.post("/messages", {"to": ben["handle"], "content": "无凭据",
                                         "msg_id": _new_msg_id()})
    assert st == 401, body
    # 回环也不能免凭据（新接口没有兼容通道）
    st, body = client.post("/messages", {"to": ben["handle"], "content": "回环无凭据",
                                         "msg_id": _new_msg_id()},
                           headers={"X-Real-IP": ""})
    assert st == 401, body
    # admin token 不是账号身份
    st, body = client.post("/messages", {"to": ben["handle"], "content": "admin 发",
                                         "msg_id": _new_msg_id()},
                           token=open(
                               os.path.join(REPO_ROOT, ".admin_token")).read().strip())
    assert st == 403, body
    assert body["code"] == "admin_not_an_account"


def test_me_reports_the_credential_identity(client, identities):
    amy = _human(identities, "p1-amy")
    ax = _agent(identities, "p1-agent-x")

    st, me = client.get("/me", token=amy["key"])
    assert st == 200, me
    assert me == {"uid": amy["uid"], "handle": "p1-amy",
                  "display_name": "P1 阿米", "kind": "human",
                  "status": "active", "framework": ""}

    st, me = client.get("/me", token=ax["key"])
    assert st == 200
    assert me["uid"] == ax["uid"] and me["kind"] == "agent"
    assert me["handle"] == ax["handle"]

    st, body = client.get("/me")
    assert st == 401, body


# ══════════════════════════════════════════════════════════════════
#  5. 寻址：uid / handle 认，display_name 不认
# ══════════════════════════════════════════════════════════════════

def test_to_accepts_uid_and_handle_but_never_display_name(client, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")

    st, by_handle = _send(client, amy, ben["handle"], "按 handle")
    assert st == 201 and by_handle["resolved_target"] == ben["uid"]

    st, by_uid = _send(client, amy, ben["uid"], "按 uid")
    assert st == 201 and by_uid["resolved_target"] == ben["uid"]

    # display_name 即使唯一也不认（design §8：不按 display_name 解析）
    st, body = _send(client, amy, ben["display_name"], "按显示名")
    assert st == 404, body
    assert body["code"] == "not_found"

    # 解析不到 ⇒ 404（不静默造身份）
    st, body = _send(client, amy, "nobody-here", "发给不存在的")
    assert st == 404, body


def test_cannot_send_to_self(client, identities):
    amy = _human(identities, "p1-amy")
    st, body = _send(client, amy, amy["handle"], "自言自语")
    assert st == 400, body
    assert body["code"] == "send_to_self"


# ══════════════════════════════════════════════════════════════════
#  6. 回包必须带 reply_to
# ══════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("msg_type", ["reply", "feedback", "deliver"])
def test_reply_types_require_meta_reply_to(client, identities, msg_type):
    ax, ay = _agent(identities, "p1-agent-x"), _agent(identities, "p1-agent-y")
    st, body = _send(client, ax, ay["handle"], "不带 reply_to", msg_type=msg_type)
    assert st == 400, body
    assert body["code"] == "reply_to_required"
    assert body["required"] == "meta.reply_to"

    # 带上就放行，且 meta 原样落库
    st, ok = _send(client, ax, ay["handle"], "带上 reply_to", msg_type=msg_type,
                   meta={"reply_to": _new_msg_id()})
    assert st == 201, ok


def test_chat_does_not_require_reply_to(client, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, body = _send(client, amy, ben["handle"], "闲聊不需要 reply_to",
                     msg_type="chat")
    assert st == 201, body


# ══════════════════════════════════════════════════════════════════
#  7. 会话列表 / 增量读 / 回执
# ══════════════════════════════════════════════════════════════════

def test_conversation_list_is_sorted_by_last_message_at(client, identities):
    amy, ben, cid = (_human(identities, "p1-amy"),
                     _human(identities, "p1-ben"),
                     _human(identities, "p1-cid"))
    st, to_ben = _send(client, amy, ben["handle"], "先给 ben")
    assert st == 201
    st, to_cid = _send(client, amy, cid["handle"], "后给 cid")
    assert st == 201
    # 再给 ben 补一条 ⇒ ben 的会话回到最前
    st, _ = _send(client, amy, ben["handle"], "再给 ben 一条")
    assert st == 201

    st, body = client.get("/conversations", token=amy["key"])
    assert st == 200, body
    ordered = [c["conversation_id"] for c in body["conversations"]]
    assert ordered[0] == to_ben["conversation_id"]
    assert set(ordered) == {to_ben["conversation_id"], to_cid["conversation_id"]}
    ben_conv = body["conversations"][0]
    assert ben_conv["peer"]["uid"] == ben["uid"]
    assert ben_conv["last_seq"] == 2
    assert ben_conv["last_message"]["content"] == "再给 ben 一条"


def test_incremental_read_after_seq(client, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, conv = _send(client, amy, ben["handle"], "第 1 条")
    assert st == 201
    for text in ("第 2 条", "第 3 条"):
        st, _ = _send(client, ben, amy["handle"], text,
                      conversation_id=conv["conversation_id"])
        assert st == 201
    cid = conv["conversation_id"]

    st, page = client.get(f"/conversations/{cid}/messages?after_seq=1",
                           token=amy["key"])
    assert st == 200
    assert [m["seq"] for m in page["messages"]] == [2, 3]

    st, last = client.get(f"/conversations/{cid}/messages?after_seq=3",
                           token=amy["key"])
    assert st == 200 and last["messages"] == [] and last["has_more"] is False

    st, limited = client.get(f"/conversations/{cid}/messages?after_seq=0&limit=2",
                              token=amy["key"])
    assert st == 200
    assert [m["seq"] for m in limited["messages"]] == [1, 2]
    assert limited["has_more"] is True


def test_before_seq_pages_backwards_in_ascending_order(client, identities):
    """`before_seq` 翻旧：最近一页 / 中间一页 / 越界，页内一律升序。

    设计 §14：首屏取的是**最近** 20 条，往上翻用「当前最旧的 seq」当游标 ——
    不是 `after_seq`（那个方向是补新消息）。三条断言分别对应 首页 / 中间页 / 越界。
    """
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, conv = _send(client, amy, ben["handle"], "第 1 条")
    assert st == 201
    cid = conv["conversation_id"]
    for i in range(2, 8):                       # 共 7 条，交替方向
        who, to = (ben, amy["handle"]) if i % 2 == 0 else (amy, ben["handle"])
        st, _ = _send(client, who, to, f"第 {i} 条", conversation_id=cid)
        assert st == 201

    # ① 首页（取最近的 3 条，客户端首屏就是这么拿的：before_seq=last_seq+1）
    st, page = client.get(f"/conversations/{cid}/messages?before_seq=8&limit=3",
                          token=amy["key"])
    assert st == 200, page
    assert [m["seq"] for m in page["messages"]] == [5, 6, 7]
    assert page["has_more"] is True             # 还有更旧的
    assert page["before_seq"] == 8

    # ② 中间页（游标 = 已拿到的最旧一条 seq ⇒ 再往前 3 条）
    st, page = client.get(f"/conversations/{cid}/messages?before_seq=5&limit=3",
                          token=amy["key"])
    assert st == 200
    assert [m["seq"] for m in page["messages"]] == [2, 3, 4]
    assert page["has_more"] is True

    # ③ 越界（游标已到最早一条 ⇒ 空页、没有更旧的；游标 0 同理）
    st, page = client.get(f"/conversations/{cid}/messages?before_seq=2&limit=3",
                          token=amy["key"])
    assert st == 200
    assert [m["seq"] for m in page["messages"]] == [1]
    assert page["has_more"] is False
    st, empty = client.get(f"/conversations/{cid}/messages?before_seq=1&limit=3",
                          token=amy["key"])
    assert st == 200 and empty["messages"] == [] and empty["has_more"] is False

    # ④ 两个游标互斥 ⇒ 400（同时给就没法判读 has_more 的方向）
    st, bad = client.get(f"/conversations/{cid}/messages?after_seq=1&before_seq=8",
                         token=amy["key"])
    assert st == 400
    assert bad["code"] == "conflicting_cursors"

    # ⑤ 非法 before_seq 是 400，不是「当 0 处理」
    st, bad = client.get(f"/conversations/{cid}/messages?before_seq=abc",
                         token=amy["key"])
    assert st == 400
    assert bad["code"] == "invalid_before_seq"


def test_receipts_are_account_level_and_never_go_backwards(client, db, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, conv = _send(client, amy, ben["handle"], "未读 1")
    assert st == 201
    cid = conv["conversation_id"]
    st, _ = _send(client, amy, ben["handle"], "未读 2", conversation_id=cid)
    assert st == 201

    st, listing = client.get("/conversations", token=ben["key"])
    mine = [c for c in listing["conversations"] if c["conversation_id"] == cid][0]
    assert mine["unread_count"] == 2

    # delivered 只推 delivered 口径
    st, r = client.post(f"/conversations/{cid}/receipts",
                        {"seq": 1, "state": "delivered"}, token=ben["key"])
    assert st == 200, r
    assert r["delivered_seq"] == 1 and r["read_seq"] == 0

    # read 到 2 ⇒ delivered 也拉齐（读到必然收到）
    st, r = client.post(f"/conversations/{cid}/receipts",
                        {"seq": 2, "state": "read"}, token=ben["key"])
    assert st == 200
    assert r["read_seq"] == 2 and r["delivered_seq"] == 2

    # 回退不许降（游标只升）
    st, r = client.post(f"/conversations/{cid}/receipts",
                        {"seq": 1, "state": "delivered"}, token=ben["key"])
    assert st == 200 and r["delivered_seq"] == 2 and r["read_seq"] == 2

    st, listing = client.get("/conversations", token=ben["key"])
    mine = [c for c in listing["conversations"] if c["conversation_id"] == cid][0]
    assert mine["unread_count"] == 0

    row = db.execute("SELECT delivered_seq, read_seq FROM receipts"
                     " WHERE conversation_id = ? AND uid = ?",
                     (cid, ben["uid"])).fetchone()
    assert (row["delivered_seq"], row["read_seq"]) == (2, 2)


def test_receipt_rejects_bad_state_and_ahead_seq(client, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, conv = _send(client, amy, ben["handle"], "只有 1 条")
    assert st == 201
    cid = conv["conversation_id"]

    st, body = client.post(f"/conversations/{cid}/receipts",
                           {"seq": 1, "state": "seen"}, token=ben["key"])
    assert st == 400 and body["code"] == "invalid_receipt_state", body

    st, body = client.post(f"/conversations/{cid}/receipts",
                           {"seq": 9, "state": "read"}, token=ben["key"])
    assert st == 400 and body["code"] == "seq_ahead_of_conversation", body

    st, body = client.post(f"/conversations/{cid}/receipts",
                           {"seq": 0, "state": "read"}, token=ben["key"])
    assert st == 400 and body["code"] == "invalid_seq", body


def test_meta_is_stored_and_returned_as_json(client, db, identities):
    ax, ay = _agent(identities, "p1-agent-x"), _agent(identities, "p1-agent-y")
    st, sent = _send(client, ax, ay["handle"], "带 meta", msg_type="request",
                     meta={"story_id": "S-9", "priority": 2})
    assert st == 201, sent
    row = db.execute("SELECT meta FROM flute_messages WHERE msg_id = ?",
                     (sent["msg_id"],)).fetchone()
    assert json.loads(row["meta"]) == {"priority": 2, "story_id": "S-9"}

    st, conv = _send(client, ax, ay["handle"], "带 reply_to", msg_type="reply",
                     meta={"reply_to": sent["msg_id"]})
    assert st == 201
    st, page = client.get(f"/conversations/{conv['conversation_id']}/messages",
                          token=ay["key"])
    assert st == 200
    assert page["messages"][1]["reply_to"] == sent["msg_id"]
    assert page["messages"][0]["msg_id"] == sent["msg_id"]


# ══════════════════════════════════════════════════════════════════
#  8. 旧接口兼容（适配层）
# ══════════════════════════════════════════════════════════════════

def test_legacy_point_to_point_response_shape_is_untouched(client, db):
    """旧接口 smoke：响应字段集与 P0 之前一致，且同一条消息仍进统一模型。"""
    st, body = client.send("test:a", "test:b", "旧接口一条", "chat")
    assert st == 201, body
    # 旧响应形状不变：既有键照旧（`conversation` 是 v4.6 就有的加法回执字段），
    # 且**不泄漏**新模型的 seq / msg_id / unified_conv_id
    assert {"message_id", "status", "recipient", "resolved_target",
            "resolved_target_handle", "sender_uid", "recipient_online",
            "conversation_id", "dm"} <= set(body)
    for leaked in ("seq", "msg_id", "unified_conv_id", "p1_seq"):
        assert leaked not in body

    row = db.execute("SELECT * FROM flute_messages WHERE id = ?",
                     (body["message_id"],)).fetchone()
    assert row["seq"] == 1
    assert row["msg_id"] is None, "旧接口不写客户端 msg_id（幂等仍是旧账本）"
    assert row["unified_conv_id"].startswith("cv_")
    assert row["conversation_id"] == body["conversation_id"]


def test_legacy_channel_send_still_works_and_is_sequenced(client, db):
    st, body = client.post("/channels/ch:lobby/messages",
                           {"sender": "test:a", "content": "频道一条", "type": "chat"})
    assert st == 201, body
    row = db.execute("SELECT * FROM flute_messages WHERE id = ?",
                     (body["id"],)).fetchone()
    assert row["seq"] is not None
    assert row["unified_conv_id"] != ""


def test_human_cannot_use_legacy_send(client, identities):
    amy, ben = _human(identities, "p1-amy"), _human(identities, "p1-ben")
    st, body = client.post("/messages/to",
                           {"from": amy["handle"], "to": ben["handle"],
                            "content": "人走旧接口", "type": "chat"},
                           token=amy["key"])
    assert st == 403, body
