"""智能体工具进度事件（`agent_progress`）验收测试

覆盖卡片 TASK-0003 的可自动断言部分：

1. 人 ↔ 智能体会话：上报 3 条 ⇒ `/events` 读到 3 条 `kind='agent_progress'`，
   payload 形状 = `{tool, state, summary, ts, turn_id}`
2. A2A 会话（两个 agent）：上报 ⇒ **204**，`events.db` 里 0 条 `agent_progress`
3. 超长 `summary` 截断到 200 字、`tool` 截断到 40 字（截断发生在落库前）
4. 非参与者上报 ⇒ **403**；无凭据 ⇒ 401；不存在的会话 ⇒ 404
5. `flute_messages` 行数与 `conversations.last_seq` **完全不变**（进度不占 seq）
6. `/stream`（SSE）也能看到 `agent_progress`（先补发历史）

身份由测试扮演内核签发（`accounts.create_human_account` + `issue_device_key`），
agent 走真实注册接口；所有读写都走真实 HTTP，SQLite 只用于核对「没被写脏」。
"""

import json
import os
import socket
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


def _new_msg_id() -> str:
    return "PRG" + uuid.uuid4().hex.upper()[:22]


# ══════════════════════════════════════════════════════════════════
#  fixtures
# ══════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def cast(flute, admin_token):
    """一个人 + 两个 agent（人↔agent 验证可见，agent↔agent 验证 A2A 门禁）。"""
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        account = accounts.create_human_account(
            handle="pg-amy", display_name="进度阿米", conn=conn)
        human = {"uid": account["uid"], "handle": "pg-amy",
                 "key": accounts.issue_device_key(account["uid"], label="test", conn=conn)}
    finally:
        conn.close()

    agents = {}
    for handle, display in (("pg-agent-x", "进度甲"), ("pg-agent-y", "进度乙")):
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
        agents[handle] = {"uid": body["uid"], "handle": handle,
                          "key": body["agent_key"], "display_name": display}

    return {"client": client, "db_path": db_path, "human": human, "agents": agents}


def _send(cast, who, to, content, *, conversation_id=None):
    body = {"to": to, "content": content, "msg_id": _new_msg_id(), "msg_type": "chat"}
    if conversation_id:
        body["conversation_id"] = conversation_id
    return cast["client"].post("/messages", body, token=who["key"])


def _progress(cast, who, conv, *, tool="terminal", state="running",
              summary="", turn_id="t1"):
    body = {"tool": tool, "state": state, "summary": summary, "turn_id": turn_id}
    return cast["client"].post(f"/conversations/{conv}/progress", body, token=who["key"])


def _events(cast, who, conv):
    status, page = cast["client"].get(
        f"/conversations/{conv}/events?after_id=0&limit=500", token=who["key"])
    assert status == 200, page
    return page["events"]


def _progress_events(cast, who, conv):
    return [e for e in _events(cast, who, conv) if e["kind"] == "agent_progress"]


def _counts(cast, conv):
    """消息行数 + seq 分配器（进度的两条「完全不变」判据）。"""
    conn = sqlite3.connect(cast["db_path"])
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT COUNT(*) AS n FROM flute_messages WHERE unified_conv_id = ?",
            (conv,)).fetchone()["n"]
        seq = conn.execute(
            "SELECT last_seq FROM conversations WHERE conversation_id = ?",
            (conv,)).fetchone()
    finally:
        conn.close()
    return int(rows), (int(seq["last_seq"]) if seq is not None else None)


def _events_db(cast):
    return os.path.join(os.path.dirname(cast["db_path"]), "events.db")


def _stored_progress(cast, conv):
    """直接读 `events.db` 核对落库（不经过任何过滤层）。"""
    conn = sqlite3.connect(_events_db(cast))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM im_events WHERE conversation_id = ? AND kind = ?"
            " ORDER BY id ASC", (conv, "agent_progress")).fetchall()
    finally:
        conn.close()
    return [{"id": int(r["id"]), "payload": json.loads(r["payload"]),
             "created_at": r["created_at"]} for r in rows]


# ══════════════════════════════════════════════════════════════════
#  1. 人类会话：上报 ⇒ /events 可见；消息面完全不动
# ══════════════════════════════════════════════════════════════════

def test_human_conversation_reports_three_progress_events(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["pg-agent-x"]

    status, sent = _send(cast, human, agent["handle"], "帮我查一下天气")
    assert status == 201, sent
    conv = sent["conversation_id"]

    before = _counts(cast, conv)

    expected = [
        {"tool": "terminal", "state": "running", "summary": "ls -la", "turn_id": "turn-1"},
        {"tool": "web_search", "state": "ok", "summary": "找到 3 条结果", "turn_id": "turn-1"},
        {"tool": "file", "state": "error", "summary": "文件不存在", "turn_id": "turn-2"},
    ]
    event_ids = []
    for item in expected:
        status, body = _progress(cast, agent, conv, **item)
        assert status == 200, body
        assert body["ok"] is True and body["event_id"] > 0, body
        event_ids.append(body["event_id"])
    assert event_ids == sorted(event_ids) and len(set(event_ids)) == 3, event_ids

    got = _progress_events(cast, agent, conv)
    assert len(got) == 3, got
    assert [e["id"] for e in got] == event_ids
    for event, item in zip(got, expected):
        payload = event["payload"]
        assert payload["tool"] == item["tool"]
        assert payload["state"] == item["state"]
        assert payload["summary"] == item["summary"]
        assert payload["turn_id"] == item["turn_id"]
        assert isinstance(payload["ts"], int) and payload["ts"] > 0
        assert set(payload) == {"tool", "state", "summary", "ts", "turn_id"}

    # 人也能读（同一套参与方口径），SSE 之外的另一条腿
    assert len(_progress_events(cast, human, conv)) == 3

    # 消息面完全不动：行数、seq 都不变（进度不占 seq、不进 flute_messages）
    assert _counts(cast, conv) == before, "进度上报改动了消息面"

    # 落库与接口一致（events.db 是真源，HTTP 只是视图）
    stored = _stored_progress(cast, conv)
    assert [s["id"] for s in stored] == event_ids
    assert [s["payload"]["tool"] for s in stored] == ["terminal", "web_search", "file"]


# ══════════════════════════════════════════════════════════════════
#  2. A2A 门禁：两个 agent ⇒ 204 且一条不写
# ══════════════════════════════════════════════════════════════════

def test_a2a_conversation_returns_204_and_writes_nothing(cast):
    ax = cast["agents"]["pg-agent-x"]
    ay = cast["agents"]["pg-agent-y"]

    status, sent = _send(cast, ax, ay["handle"], "A2A 通知：任务已下发")
    assert status == 201, sent
    conv = sent["conversation_id"]
    before = _counts(cast, conv)

    for who in (ax, ay):
        status, body = _progress(cast, who, conv, tool="terminal",
                                 state="running", summary="agent 自己的活儿")
        assert status == 204, (who["handle"], status, body)
        assert body in ({}, None), body          # 204 无体

    # events.db 里零条（直接查库，不依赖接口过滤）
    assert _stored_progress(cast, conv) == []

    # /events 视角同样看不到
    assert _progress_events(cast, ax, conv) == []

    # 消息面：行数与 seq 都没动
    assert _counts(cast, conv) == before


# ══════════════════════════════════════════════════════════════════
#  3. 截断：落库前就把长文剪掉
# ══════════════════════════════════════════════════════════════════

def test_long_fields_are_truncated_before_storage(cast):
    human = cast["human"]
    agent = cast["agents"]["pg-agent-x"]
    status, sent = _send(cast, human, agent["handle"], "长文本截断")
    assert status == 201, sent
    conv = sent["conversation_id"]

    long_tool = "tool-" + "x" * 80
    long_summary = "查" * 500
    status, body = _progress(cast, agent, conv, tool=long_tool,
                             summary=long_summary, turn_id="turn-long")
    assert status == 200, body
    assert len(body["progress"]["tool"]) == 40
    assert len(body["progress"]["summary"]) == 200

    stored = _stored_progress(cast, conv)
    assert len(stored) == 1, stored
    assert len(stored[0]["payload"]["tool"]) == 40
    assert len(stored[0]["payload"]["summary"]) == 200
    assert stored[0]["payload"]["summary"].startswith("查")


# ══════════════════════════════════════════════════════════════════
#  4. 鉴权与形状
# ══════════════════════════════════════════════════════════════════

def test_non_participant_is_forbidden(cast):
    client, human = cast["client"], cast["human"]
    agent = cast["agents"]["pg-agent-x"]
    other = cast["agents"]["pg-agent-y"]

    status, sent = _send(cast, human, agent["handle"], "只有我俩")
    assert status == 201, sent
    conv = sent["conversation_id"]

    status, body = _progress(cast, other, conv)
    assert status == 403, body
    assert body.get("code") == "not_participant", body
    assert _stored_progress(cast, conv) == []

    # 不存在的会话 ⇒ 404（会话 id 不做探针）
    status, body = _progress(cast, agent, "cv_does_not_exist")
    assert status == 404, body


def test_progress_requires_credentials(cast):
    human = cast["human"]
    agent = cast["agents"]["pg-agent-x"]
    status, sent = _send(cast, human, agent["handle"], "无凭据")
    assert status == 201, sent
    conv = sent["conversation_id"]

    req = urllib.request.Request(
        f"{cast['client'].base}/api/v1/conversations/{conv}/progress",
        data=json.dumps({"tool": "terminal", "state": "running"}).encode(),
        method="POST")
    req.add_header("Content-Type", "application/json")
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(req, timeout=10)
    assert exc.value.code == 401
    assert _stored_progress(cast, conv) == []


def test_invalid_shape_is_rejected_before_storage(cast):
    human = cast["human"]
    agent = cast["agents"]["pg-agent-x"]
    status, sent = _send(cast, human, agent["handle"], "形状校验")
    assert status == 201, sent
    conv = sent["conversation_id"]

    status, body = _progress(cast, agent, conv, tool="")
    assert status == 400, body
    assert body.get("code") == "invalid_progress", body

    status, body = _progress(cast, agent, conv, state="halfway")
    assert status == 400, body
    assert body.get("code") == "invalid_progress", body

    # 缺 state ⇒ 缺省 running（适配器只报「开始了」也合法）
    status, body = _progress(cast, agent, conv, state=None)
    assert status == 200, body
    assert body["progress"]["state"] == "running"

    assert len(_stored_progress(cast, conv)) == 1


# ══════════════════════════════════════════════════════════════════
#  5. SSE：进度也能从 /stream 看到（补发历史）
# ══════════════════════════════════════════════════════════════════

class _SSE:
    """最小 SSE 客户端：拿响应头 + 收若干帧（`: ping` 注释行忽略）。"""

    def __init__(self, port, conv, token, after_id=0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.buf = b""
        self.sock.sendall(
            (f"GET /api/v1/conversations/{conv}/stream?after_id={after_id} HTTP/1.1\r\n"
             f"Host: 127.0.0.1:{port}\r\n"
             f"Authorization: Bearer {token}\r\n"
             "Accept: text/event-stream\r\n\r\n").encode())
        while b"\r\n\r\n" not in self.buf:
            chunk = self.sock.recv(4096)
            assert chunk, "响应头之前连接就断了"
            self.buf += chunk
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        self.head = head.decode("utf-8", "replace")

    def frames(self, timeout=3.0):
        """收帧直到 `timeout` 用尽（不因「收到一帧就返回」而漏掉后续帧）。"""
        deadline = time.time() + timeout
        frames = []
        while time.time() < deadline:
            while b"\n\n" in self.buf:
                raw, self.buf = self.buf.split(b"\n\n", 1)
                text = raw.decode("utf-8", "replace")
                if text.startswith(":") or not text.strip():
                    continue
                frame = {"id": None, "event": "", "data": ""}
                for line in text.split("\n"):
                    if line.startswith("id: "):
                        frame["id"] = int(line[4:])
                    elif line.startswith("event: "):
                        frame["event"] = line[7:]
                    elif line.startswith("data: "):
                        frame["data"] = line[6:]
                frame["payload"] = json.loads(frame["data"]) if frame["data"] else {}
                frames.append(frame)
            self.sock.settimeout(0.05)
            try:
                chunk = self.sock.recv(4096)
            except socket.timeout:
                continue
            if not chunk:
                break
            self.buf += chunk
        return frames

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def test_stream_replays_agent_progress(cast):
    human = cast["human"]
    agent = cast["agents"]["pg-agent-x"]
    port = int(cast["client"].base.rsplit(":", 1)[1])

    status, sent = _send(cast, human, agent["handle"], "看看进度流")
    assert status == 201, sent
    conv = sent["conversation_id"]

    status, body = _progress(cast, agent, conv, tool="terminal",
                             state="running", summary="正在跑", turn_id="turn-sse")
    assert status == 200, body
    progress_event_id = body["event_id"]

    sse = _SSE(port, conv, human["key"], after_id=0)
    try:
        assert "200" in sse.head.splitlines()[0], sse.head
        frames = sse.frames(timeout=2.0)
    finally:
        sse.close()

    progress_frames = [f for f in frames if f["event"] == "agent_progress"]
    assert [f["id"] for f in progress_frames] == [progress_event_id], frames
    assert progress_frames[0]["payload"]["tool"] == "terminal"
    assert progress_frames[0]["payload"]["state"] == "running"


# ══════════════════════════════════════════════════════════════════
#  6. 保留期：进度 7 天、消息 30 天（复用同一套 prune）
# ══════════════════════════════════════════════════════════════════

def test_progress_expires_in_seven_days_but_messages_do_not(cast, monkeypatch):
    """进度按 7 天清、消息按 30 天清 —— 同一次巡检、两套保留期。"""
    monkeypatch.setenv("FLUTE_DATA_DIR", os.path.dirname(cast["db_path"]))
    import im_events

    im_events.init_events_db()
    conv = "cv_prune_progress"
    fresh = im_events.append_event(
        conv, "agent_progress",
        {"tool": "terminal", "state": "running", "summary": "", "ts": 1, "turn_id": "t"})
    stale = im_events.append_event(
        conv, "agent_progress",
        {"tool": "file", "state": "ok", "summary": "", "ts": 1, "turn_id": "t"})
    old_message = im_events.append_event(conv, "message", {"content": "九天的消息"})

    conn = sqlite3.connect(_events_db(cast))
    try:
        conn.execute(
            "UPDATE im_events SET created_at = datetime('now','localtime','-3 days')"
            " WHERE id = ?", (fresh,))
        conn.execute(
            "UPDATE im_events SET created_at = datetime('now','localtime','-9 days')"
            " WHERE id IN (?, ?)", (stale, old_message))
        conn.commit()
    finally:
        conn.close()

    im_events.prune(days=30, progress_days=7)

    conn = sqlite3.connect(_events_db(cast))
    try:
        left = {int(r[0]) for r in conn.execute(
            "SELECT id FROM im_events WHERE conversation_id = ?", (conv,)).fetchall()}
    finally:
        conn.close()
    assert fresh in left, "3 天前的进度还在保留期内"
    assert stale not in left, "9 天前的进度必须被清（7 天保留期）"
    assert old_message in left, "9 天前的消息仍在 30 天保留期内"
