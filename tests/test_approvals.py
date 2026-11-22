"""授权对象（approvals）验收测试

覆盖设计 `shepherd-flow/docs/design/approval.md` §11 的六组判据：

1. agent 申请 ⇒ 201；human 决策 ⇒ 200，库里 `status=approved`，
   `events.db` 有 `approval_request` / `approval_resolved` 两条；
   并且**消息面完全不动**（`flute_messages` 行数、`conversations.last_seq` 都不变）
2. 重复决策 ⇒ 409；过期后决策 ⇒ 410 且落 `status=expired`
3. agent 调 resolve ⇒ 403；human 调申请 ⇒ 403；非参与者 ⇒ 404；无凭据 ⇒ 401
4. 过期巡检：`expires_at` 改到过去 ⇒ ≤10s 变 `expired`，写事件，且申请方 agent
   在 WS 上收到 `{"type":"approval_result","status":"expired"}` 控制帧
5. 形状：`title ≤ 120` / `body ≤ 2000` 截断；`actions` 1..4 个、choice 唯一、
   style 白名单；决策值必须落在申请时的 actions 里
6. 授权不是消息：全程不写 `flute_messages`、不占 seq、不进 A2A 状态机

身份由测试扮演内核签发（`accounts.create_human_account` + `issue_device_key`），
agent 走真实注册接口；读写全走真实 HTTP + 真实 WS，SQLite 只用于核对落库。
"""

import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts  # noqa: E402
from flute_ws import WsLiveClient  # noqa: E402

ACTIONS = [
    {"label": "允许一次", "choice": "allow_once", "style": "primary"},
    {"label": "拒绝", "choice": "deny", "style": "danger"},
]


def _new_msg_id() -> str:
    return "APR" + uuid.uuid4().hex.upper()[:22]


# ══════════════════════════════════════════════════════════════════
#  fixtures
# ══════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def cast(flute, admin_token):
    """一个人 + 两个 agent（一个申请，一个验证越权）。"""
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        account = accounts.create_human_account(
            handle="ap-amy", display_name="授权阿米", conn=conn)
        human = {"uid": account["uid"], "handle": "ap-amy", "kind": "human",
                 "key": accounts.issue_device_key(account["uid"], label="test", conn=conn)}
    finally:
        conn.close()

    agents = {}
    for handle, display in (("ap-agent-x", "授权甲"), ("ap-agent-y", "授权乙")):
        status, body = client.post(
            "/agents", {"handle": handle, "display_name": display, "framework": "test"},
            token=admin_token)
        assert status in (201, 409), (status, body)
        if status == 409:                      # 同 session 重跑：复用既有身份
            status, body = client.post(
                "/agents", {"legacy_id": handle, "handle": handle,
                            "display_name": display},
                token=admin_token)
            assert status == 201, (status, body)
        agents[handle] = {"uid": body["uid"], "handle": handle, "kind": "agent",
                          "key": body["agent_key"], "display_name": display}

    return {"client": client, "db_path": db_path, "human": human, "agents": agents}


def _send(cast, who, to, content="需要你确认一下"):
    return cast["client"].post("/messages", {
        "to": to, "content": content, "msg_id": _new_msg_id(), "msg_type": "chat",
    }, token=who["key"])


def _conversation(cast):
    """人 → agent 的一条会话（申请的 agent 必须是参与者）。"""
    human, agent = cast["human"], cast["agents"]["ap-agent-x"]
    status, sent = _send(cast, human, agent["handle"])
    assert status == 201, sent
    return sent["conversation_id"]


def _request(client, who, conv, *, title="执行 rm -rf build/", body="工作区外写入",
             actions=None):
    return client.post(f"/conversations/{conv}/approvals", {
        "title": title, "body": body,
        "actions": ACTIONS if actions is None else actions,
    }, token=who["key"])


def _resolve(client, who, conv, approval_id, choice):
    return client.post(f"/conversations/{conv}/approvals/{approval_id}/resolve",
                       {"choice": choice}, token=who["key"])


def _list(client, who, conv, status=""):
    suffix = f"?status={status}" if status else ""
    return client.get(f"/conversations/{conv}/approvals{suffix}", token=who["key"])


def _db(cast, sql, params=()):
    conn = sqlite3.connect(cast["db_path"])
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _approval_row(cast, approval_id):
    rows = _db(cast, "SELECT * FROM approvals WHERE approval_id = ?", (approval_id,))
    return rows[0] if rows else None


def _counts(cast, conv):
    """消息行数 + seq 分配器（「授权不是消息」的两条判据）。"""
    rows = _db(cast, "SELECT COUNT(*) AS n FROM flute_messages WHERE unified_conv_id = ?",
               (conv,))[0]["n"]
    seq = _db(cast, "SELECT last_seq FROM conversations WHERE conversation_id = ?", (conv,))
    return int(rows), (int(seq[0]["last_seq"]) if seq else None)


def _events_db(cast):
    return os.path.join(os.path.dirname(cast["db_path"]), "events.db")


def _approval_events(cast, conv):
    """直接读 events.db（不经过任何过滤层），按 id 升序。"""
    conn = sqlite3.connect(_events_db(cast))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM im_events WHERE conversation_id = ? AND kind LIKE 'approval%'"
            " ORDER BY id ASC", (conv,)).fetchall()
    finally:
        conn.close()
    return [{"id": int(r["id"]), "kind": r["kind"], "payload": json.loads(r["payload"])}
            for r in rows]


def _set_expires_at(cast, approval_id, seconds_ago=1):
    conn = sqlite3.connect(cast["db_path"])
    try:
        conn.execute(
            "UPDATE approvals SET expires_at = datetime('now','localtime', ?)"
            " WHERE approval_id = ?", (f"-{int(seconds_ago)} seconds", approval_id))
        conn.commit()
    finally:
        conn.close()


# ══════════════════════════════════════════════════════════════════
#  1. 申请 → 决策 → 事件落库；消息面完全不动
# ══════════════════════════════════════════════════════════════════

def test_agent_requests_and_human_resolves(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)
    before = _counts(cast, conv)

    status, created = _request(client, agent, conv)
    assert status == 201, created
    assert created["status"] == "pending"
    approval_id = created["approval_id"]
    assert approval_id.startswith("ap_")

    row = _approval_row(cast, approval_id)
    assert row is not None
    assert row["conversation_id"] == conv
    assert row["agent_uid"] == agent["uid"]
    assert row["status"] == "pending"
    assert row["decided_by"] == "" and row["choice"] == ""
    # expires_at 默认 = created_at + approval_timeout（300s）
    created_at = time.mktime(time.strptime(row["created_at"], "%Y-%m-%d %H:%M:%S"))
    expires_at = time.mktime(time.strptime(row["expires_at"], "%Y-%m-%d %H:%M:%S"))
    assert 290 <= expires_at - created_at <= 310, row["expires_at"]
    assert created["expires_at"] == row["expires_at"]

    # 待办：人读得到，形状与申请一致（卡片按 actions 渲染，不写死文案）
    status, pending = _list(client, human, conv, "pending")
    assert status == 200, pending
    assert pending["count"] == 1, pending
    item = pending["approvals"][0]
    assert item["approval_id"] == approval_id
    assert item["actions"] == ACTIONS
    assert item["title"] == "执行 rm -rf build/"

    # 决策
    status, decided = _resolve(client, human, conv, approval_id, "allow_once")
    assert status == 200, decided
    assert decided["status"] == "approved"
    assert decided["choice"] == "allow_once"
    assert decided["decided_by"] == human["uid"]
    assert decided["decided_at"]

    row = _approval_row(cast, approval_id)
    assert row["status"] == "approved"
    assert row["choice"] == "allow_once"
    assert row["decided_by"] == human["uid"]

    # 待办归零、已办可查
    status, pending = _list(client, human, conv, "pending")
    assert status == 200 and pending["count"] == 0, pending
    status, approved = _list(client, human, conv, "approved")
    assert status == 200 and approved["count"] == 1, approved
    # agent 也是参与者 ⇒ 可读（回传靠控制帧，对账靠这个接口）
    assert _list(client, agent, conv, "approved")[0] == 200

    # 事件账本：两条，都带 approval_id / status
    events = _approval_events(cast, conv)
    assert [e["kind"] for e in events] == ["approval_request", "approval_resolved"], events
    assert events[0]["payload"]["approval_id"] == approval_id
    assert events[0]["payload"]["status"] == "pending"
    assert events[0]["payload"]["actions"] == ACTIONS
    assert events[1]["payload"]["approval_id"] == approval_id
    assert events[1]["payload"]["status"] == "approved"
    assert events[1]["payload"]["choice"] == "allow_once"
    assert events[1]["payload"]["decided_by"] == human["uid"]

    # 授权不是消息：行数与 seq 都没动
    assert _counts(cast, conv) == before, "授权改动了消息面"


def test_deny_choice_maps_to_denied(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)

    status, created = _request(client, agent, conv)
    assert status == 201, created
    status, decided = _resolve(client, human, conv, created["approval_id"], "deny")
    assert status == 200, decided
    assert decided["status"] == "denied"
    assert _approval_row(cast, created["approval_id"])["status"] == "denied"


# ══════════════════════════════════════════════════════════════════
#  2. 重复决策 409 / 过期 410
# ══════════════════════════════════════════════════════════════════

def test_duplicate_resolve_is_conflict(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)

    status, created = _request(client, agent, conv)
    assert status == 201, created
    aid = created["approval_id"]

    assert _resolve(client, human, conv, aid, "allow_once")[0] == 200
    status, body = _resolve(client, human, conv, aid, "deny")
    assert status == 409, body
    assert body["code"] == "already_decided", body
    assert body["status"] == "approved", body
    # 决策不可改
    assert _approval_row(cast, aid)["choice"] == "allow_once"


def test_resolve_after_expiry_is_gone_and_marks_expired(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)

    status, created = _request(client, agent, conv)
    assert status == 201, created
    aid = created["approval_id"]

    _set_expires_at(cast, aid)                 # 时间推到过去（不走巡检，直接决策）
    status, body = _resolve(client, human, conv, aid, "allow_once")
    assert status == 410, body
    assert body["code"] == "expired", body

    row = _approval_row(cast, aid)
    assert row["status"] == "expired"
    assert row["choice"] == "" and row["decided_by"] == ""
    # 过期这一刻要有事件（fail-closed 判定的留痕）
    events = _approval_events(cast, conv)
    assert [e["kind"] for e in events] == ["approval_request", "approval_resolved"]
    assert events[-1]["payload"]["status"] == "expired"


# ══════════════════════════════════════════════════════════════════
#  3. 越权与身份
# ══════════════════════════════════════════════════════════════════

def test_role_and_participant_guards(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    other = cast["agents"]["ap-agent-y"]
    conv = _conversation(cast)

    status, created = _request(client, agent, conv)
    assert status == 201, created
    aid = created["approval_id"]

    # agent 不能决策
    status, body = _resolve(client, agent, conv, aid, "allow_once")
    assert status == 403, body
    assert body["code"] == "not_human", body

    # human 不能申请
    status, body = _request(client, human, conv)
    assert status == 403, body
    assert body["code"] == "not_agent", body

    # 非参与者：读写都 404（会话 id 不做探针）
    status, body = _request(client, other, conv)
    assert status == 404, body
    status, body = _list(client, other, conv)
    assert status == 404, body
    status, body = _resolve(client, other, conv, aid, "allow_once")
    assert status == 404, body

    # 无凭据 ⇒ 401
    req = urllib.request.Request(
        f"{client.base}/api/v1/conversations/{conv}/approvals",
        data=json.dumps({"title": "x", "actions": ACTIONS}).encode(), method="POST")
    req.add_header("Content-Type", "application/json")
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(req, timeout=10)
    assert exc.value.code == 401

    # 都没落库 / 都没改动状态
    assert _approval_row(cast, aid)["status"] == "pending"


# ══════════════════════════════════════════════════════════════════
#  4. 过期巡检（后台线程）+ 控制帧
# ══════════════════════════════════════════════════════════════════

def test_sweeper_expires_pending_and_pushes_control_frame(cast, ws_url):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)

    probe = WsLiveClient(ws_url, agent["key"])
    probe.connect()
    try:
        first = probe.next_frame(timeout=8)
        assert isinstance(first, dict) and first.get("event") == "connected", first
        probe.drain()

        status, created = _request(client, agent, conv)
        assert status == 201, created
        aid = created["approval_id"]

        _set_expires_at(cast, aid, seconds_ago=1)

        deadline = time.time() + 10                # 巡检周期 5s ⇒ 10s 内必须收敛
        row = None
        while time.time() < deadline:
            row = _approval_row(cast, aid)
            if row is not None and row["status"] == "expired":
                break
            time.sleep(0.25)
        assert row is not None and row["status"] == "expired", row

        # 控制帧：不进消息流，只推给申请方 agent
        # （legacy 设备队列是常驻的 ⇒ 可能还压着前面用例的帧；按 approval_id 挑本条）
        frame = None
        deadline = time.time() + 6
        while time.time() < deadline and frame is None:
            for item in probe.collect(timeout=1):
                if (isinstance(item, dict) and item.get("type") == "approval_result"
                        and item.get("approval_id") == aid):
                    frame = item
                    break
        assert frame is not None, "没收到本条授权的控制帧"
        assert frame["status"] == "expired"
        assert frame["choice"] == "" and frame["decided_by"] == ""

        events = _approval_events(cast, conv)
        assert [e["kind"] for e in events] == ["approval_request", "approval_resolved"]
        assert events[-1]["payload"]["status"] == "expired"
    finally:
        probe.shutdown()

    # 巡检不会重复播报（幂等）
    time.sleep(6)
    assert len(_approval_events(cast, conv)) == 2


# ══════════════════════════════════════════════════════════════════
#  5. 形状校验（落库前完成）
# ══════════════════════════════════════════════════════════════════

def test_shape_validation_and_truncation(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)

    # actions 缺失 / 过多 / choice 重复 / style 不在白名单
    for bad_actions, label in ((None, "missing"),):
        status, body = client.post(f"/conversations/{conv}/approvals",
                                   {"title": "x", "actions": bad_actions},
                                   token=agent["key"])
        assert status == 400 and body["code"] == "invalid_actions", (label, status, body)

    too_many = [{"label": f"b{i}", "choice": f"c{i}"} for i in range(5)]
    status, body = _request(client, agent, conv, actions=too_many)
    assert status == 400 and body["code"] == "invalid_actions", body

    dup = [{"label": "a", "choice": "same"}, {"label": "b", "choice": "same"}]
    status, body = _request(client, agent, conv, actions=dup)
    assert status == 400 and body["code"] == "invalid_actions", body

    bad_style = [{"label": "a", "choice": "ok", "style": "rainbow"}]
    status, body = _request(client, agent, conv, actions=bad_style)
    assert status == 400 and body["code"] == "invalid_actions", body

    # title 必填
    status, body = _request(client, agent, conv, title="   ")
    assert status == 400 and body["code"] == "invalid_title", body

    # 超长 title / body 截断（120 / 2000）
    status, created = _request(client, agent, conv,
                               title="标" * 300, body="体" * 5000)
    assert status == 201, created
    row = _approval_row(cast, created["approval_id"])
    assert len(row["title"]) == 120
    assert len(row["body"]) == 2000

    # 决策值必须落在申请时的 actions 里
    status, body = _resolve(client, human, conv, created["approval_id"], "rm_rf")
    assert status == 400 and body["code"] == "invalid_choice", body
    assert body["allowed"] == ["allow_once", "deny"]
    assert _approval_row(cast, created["approval_id"])["status"] == "pending"

    # status 过滤值非法 ⇒ 400
    status, body = _list(client, human, conv, "whatever")
    assert status == 400 and body["code"] == "invalid_status", body


# ══════════════════════════════════════════════════════════════════
#  6. 授权不占 seq、不进 A2A 状态机
# ══════════════════════════════════════════════════════════════════

def test_approvals_never_touch_message_surface(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["ap-agent-x"]
    conv = _conversation(cast)
    before = _counts(cast, conv)

    def _kinds():
        conn = sqlite3.connect(_events_db(cast))
        try:
            return [r[0] for r in conn.execute(
                "SELECT kind FROM im_events WHERE conversation_id = ? ORDER BY id", (conv,))]
        finally:
            conn.close()

    baseline = _kinds()                        # 会话自带那条人消息的 message 事件

    for _ in range(3):
        status, created = _request(client, agent, conv)
        assert status == 201, created

    assert _counts(cast, conv) == before
    # 事件账本：只多了三条 approval_request，没有 message 事件被顺带写出来
    assert _kinds() == baseline + ["approval_request"] * 3
