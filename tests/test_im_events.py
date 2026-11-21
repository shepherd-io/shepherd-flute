"""事件账本（P0-A）验收测试

覆盖 P0-A 卡片要求：

1. `events.db` 是**独立文件**（WAL，0600），不写进 `flute.db`
2. `append_event / list_events / prune` 的账本语义（单调 id、增量游标、保留 30 天）
3. 消息落库后自动写一条 `kind=message`（payload = `message_payload()` 原样）
4. `GET /conversations/{id}/events`：参与者可读、无凭据 401、非参与者 404
5. `GET /conversations/{id}/stream`：先补发历史再推新（1 秒内到），`after_id` 重连不重复，
   断开后订阅退订（`/connections.metrics.im_stream_subscribers` 落回 0）

跑到 HTTP/SSE 的那几例走真实实例（conftest 起的隔离子进程）；账本语义那几例
直接调模块（`prune` 没有 API 面）。两边指向**同一个**临时 data 目录。
"""

import json
import os
import socket
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts          # noqa: E402

HOST, PORT = "127.0.0.1", 0          # PORT 由 flute fixture 填


def _new_msg_id() -> str:
    return "EVT" + uuid.uuid4().hex.upper()[:22]


# ══════════════════════════════════════════════════════════════════
#  fixtures
# ══════════════════════════════════════════════════════════════════

@pytest.fixture
def ledger(flute, monkeypatch):
    """把本进程的 `FLUTE_DATA_DIR` 指到隔离子进程的 data 目录，再导入账本模块。"""
    data_dir = os.path.dirname(flute[1])
    monkeypatch.setenv("FLUTE_DATA_DIR", data_dir)
    import im_events
    im_events.init_events_db()
    return im_events, data_dir


@pytest.fixture(scope="session")
def people(flute):
    """两个人 + 一个 agent（建会话用）。人由「内核」直接签发 device_key。"""
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    humans = {}
    try:
        for handle, display in (("evt-amy", "事件阿米"), ("evt-ben", "事件本")):
            account = accounts.create_human_account(handle=handle, display_name=display,
                                                    conn=conn)
            humans[handle] = {
                "uid": account["uid"], "handle": handle, "display_name": display,
                "key": accounts.issue_device_key(account["uid"], label="test", conn=conn),
            }
    finally:
        conn.close()
    return {"humans": humans, "client": client}


@pytest.fixture
def http_port(client):
    return int(client.base.rsplit(":", 1)[1])


def _send(client, who, to, content="", *, conversation_id="", msg_id=None, msg_type="chat"):
    body = {"to": to, "content": content, "msg_id": msg_id or _new_msg_id(),
            "msg_type": msg_type}
    if conversation_id:
        body["conversation_id"] = conversation_id
    return client.post("/messages", body, token=who["key"])


# ══════════════════════════════════════════════════════════════════
#  1. 账本语义（模块级）
# ══════════════════════════════════════════════════════════════════

def test_events_db_is_a_separate_private_file(ledger, flute):
    im_events, data_dir = ledger
    path = im_events.events_db_path()
    assert os.path.basename(path) == "events.db"
    assert os.path.dirname(path) == os.path.dirname(flute[1])   # 同一 data 目录
    assert path != flute[1]                                     # 但**不是** flute.db

    im_events.append_event("cv_private", "typing", {"typing": True})

    assert os.path.exists(path)
    assert oct(os.stat(path).st_mode & 0o777) == "0o600", "事件账本必须 0600"
    # WAL：账本自己的连接上生效（不是 flute.db 的模式）
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    finally:
        conn.close()

    # 事件不进 flute.db：消息库里不应出现任何事件表
    msg_db = sqlite3.connect(flute[1])
    try:
        names = {r[0] for r in msg_db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    finally:
        msg_db.close()
    assert "im_events" not in names, "事件账本不许混进 flute.db（设计 §八）"


def test_append_event_ids_are_monotonic_and_payload_roundtrips(ledger):
    im_events, _ = ledger
    conv = "cv_append"
    first = im_events.append_event(conv, "tool_start", {"tool": "read_file"})
    second = im_events.append_event(conv, "tool_end", {"tool": "read_file", "ok": True})
    assert second > first

    page = im_events.list_events(conv, after_id=0)
    assert [e["id"] for e in page["events"]] == [first, second]
    assert [e["kind"] for e in page["events"]] == ["tool_start", "tool_end"]
    assert page["events"][0]["payload"] == {"tool": "read_file"}
    assert page["has_more"] is False

    # 白名单：未知 kind 不进账本（拼错就是脏数据）
    with pytest.raises(ValueError):
        im_events.append_event(conv, "tool_typo", {})
    # 事件面只收 dict（前端要直接渲染，不接受裸字符串）
    with pytest.raises(ValueError):
        im_events.append_event(conv, "error", "boom")   # type: ignore[arg-type]


def test_list_events_cursor_is_exclusive_and_paginates(ledger):
    im_events, _ = ledger
    conv = "cv_cursor"
    ids = [im_events.append_event(conv, "message", {"n": i}) for i in range(5)]

    page = im_events.list_events(conv, after_id=0, limit=2)
    assert [e["id"] for e in page["events"]] == ids[:2]
    assert page["has_more"] is True

    rest = im_events.list_events(conv, after_id=ids[1], limit=10)
    assert [e["id"] for e in rest["events"]] == ids[2:]
    assert rest["has_more"] is False

    # 游标是**排他**的：after_id = 最大 id ⇒ 空页（断线重连不重复的根据）
    tail = im_events.list_events(conv, after_id=ids[-1])
    assert tail["events"] == []

    for bad in ("abc", "-1", "1.5"):
        with pytest.raises(im_events.BadEventCursor):
            im_events.list_events(conv, after_id=bad)


def test_prune_deletes_only_events_older_than_retention(ledger):
    im_events, data_dir = ledger
    conv = "cv_prune"
    fresh = im_events.append_event(conv, "message", {"fresh": True})
    # 造一条 40 天前的事件（直接进库：账本本身不提供「写旧时间」的口子）
    conn = sqlite3.connect(os.path.join(data_dir, "events.db"))
    try:
        conn.execute(
            "INSERT INTO im_events (conversation_id, kind, payload, created_at)"
            " VALUES (?, 'message', '{}', datetime('now','localtime','-40 days'))",
            (conv,))
        conn.commit()
    finally:
        conn.close()

    deleted = im_events.prune(days=30)
    assert deleted == 1, f"只该删掉那一条 40 天前的事件，实际 {deleted}"
    remaining = [e["id"] for e in im_events.list_events(conv)["events"]]
    assert remaining == [fresh]


# ══════════════════════════════════════════════════════════════════
#  2. 写入时机：消息落库 ⇒ 一条 kind=message 事件
# ══════════════════════════════════════════════════════════════════

def test_message_write_lands_an_event_with_renderable_payload(people):
    client = people["client"]
    amy = people["humans"]["evt-amy"]
    ben = people["humans"]["evt-ben"]

    status, sent = _send(client, amy, ben["handle"], "带换行的\n第二条")
    assert status == 201, sent

    status, page = client.get(f"/conversations/{sent['conversation_id']}/events"
                              f"?after_id=0", token=amy["key"])
    assert status == 200, page
    assert page["conversation_id"] == sent["conversation_id"]
    assert page["after_id"] == 0
    kinds = [e["kind"] for e in page["events"]]
    assert kinds == ["message"], kinds

    payload = page["events"][0]["payload"]
    # payload 就是 message_payload()：前端可直接渲染（字段与 /messages 一致）
    for field in ("id", "msg_id", "conversation_id", "seq", "sender_uid",
                  "sender_handle", "sender_kind", "msg_type", "content",
                  "meta", "reply_to", "delivery_status", "created_at"):
        assert field in payload, field
    assert payload["seq"] == sent["seq"]
    assert payload["sender_uid"] == amy["uid"]
    assert payload["sender_kind"] == "human"
    assert payload["content"] == "带换行的\n第二条"

    # 幂等重发不产生第二条事件（事件 = 落库次数，不是请求次数）
    status, again = _send(client, amy, ben["handle"], "带换行的\n第二条",
                          msg_id=sent["msg_id"])
    assert status == 200 and again["duplicate"] is True
    status, page2 = client.get(f"/conversations/{sent['conversation_id']}/events"
                               f"?after_id=0", token=ben["key"])
    assert status == 200
    assert len(page2["events"]) == 1


# ══════════════════════════════════════════════════════════════════
#  3. 读接口鉴权
# ══════════════════════════════════════════════════════════════════

def test_events_read_requires_participant_credentials(people, client):
    amy = people["humans"]["evt-amy"]
    ben = people["humans"]["evt-ben"]
    status, sent = _send(client, amy, ben["handle"], "只有我俩能看到")
    assert status == 201
    conv = sent["conversation_id"]

    # 无凭据 ⇒ 401
    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(f"{client.base}/api/v1/conversations/{conv}/events",
                               timeout=10)
    assert exc.value.code == 401

    # 无效凭据 ⇒ 401
    status, body = client.get(f"/conversations/{conv}/events", token="flute_ak_bogus")
    assert status == 401, body

    # 非参与者 ⇒ 404（与 /messages 同口径：会话 id 不做探针，不区分「无权」与「不存在」）
    stranger_status, stranger = client.post(
        "/agents", {"handle": "evt-stranger", "display_name": "事件路人",
                    "framework": "test"},
        token=open(os.path.join(REPO_ROOT, ".admin_token")).read().strip())
    assert stranger_status in (201, 409), stranger
    if stranger_status == 409:
        stranger_status, stranger = client.post(
            "/agents", {"legacy_id": "evt-stranger", "handle": "evt-stranger",
                        "display_name": "事件路人"},
            token=open(os.path.join(REPO_ROOT, ".admin_token")).read().strip())
        assert stranger_status == 201, stranger
    status, body = client.get(f"/conversations/{conv}/events",
                              token=stranger["agent_key"])
    assert status == 404, body

    # 两个参与者都能读（人 + agent 凭据同一口径）
    for who in (amy, ben):
        status, page = client.get(f"/conversations/{conv}/events", token=who["key"])
        assert status == 200, page
        assert len(page["events"]) == 1


# ══════════════════════════════════════════════════════════════════
#  4. SSE：补发历史 + 实时推送 + 重连不重复 + 订阅不泄漏
# ══════════════════════════════════════════════════════════════════

class _SSE:
    """最小 SSE 客户端（原始 socket：要精确控制「挂住」这件事）。"""

    def __init__(self, port, conv, token, after_id=0):
        self.sock = socket.create_connection((HOST, port), timeout=10)
        self.buf = b""
        self.sock.sendall(
            (f"GET /api/v1/conversations/{conv}/stream?after_id={after_id} HTTP/1.1\r\n"
             f"Host: {HOST}:{port}\r\nAuthorization: Bearer {token}\r\n"
             "Accept: text/event-stream\r\n\r\n").encode())
        while b"\r\n\r\n" not in self.buf:
            chunk = self.sock.recv(4096)
            assert chunk, "响应头之前连接就断了"
            self.buf += chunk
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        self.head = head.decode("utf-8", "replace")

    def frames(self, timeout=3.0):
        """阻塞收帧直到超时，返回 [{id, event, data}]（忽略注释行 `: ping`）。"""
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
            if frames:
                break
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


def _subscribers(client) -> int:
    status, body = client.get("/connections")
    assert status == 200, body
    return body["metrics"]["im_stream_subscribers"]


def _wait_subscribers(client, expected: int, timeout: float = 5.0) -> bool:
    """等服务端把订阅数降到 `expected`（断线探测是 0.5s 粒度，需要等一小会儿）。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if _subscribers(client) == expected:
            return True
        time.sleep(0.05)
    return False


def test_stream_replays_history_then_pushes_live_events(people, client, http_port):
    amy = people["humans"]["evt-amy"]
    ben = people["humans"]["evt-ben"]
    status, first = _send(client, amy, ben["handle"], "流之前的一条")
    assert status == 201
    conv = first["conversation_id"]

    status, page = client.get(f"/conversations/{conv}/events", token=amy["key"])
    base_id = page["events"][-1]["id"]

    sse = _SSE(http_port, conv, amy["key"], after_id=0)
    try:
        assert "200" in sse.head.splitlines()[0]
        assert "text/event-stream" in sse.head
        assert "X-Accel-Buffering: no" in sse.head
        # ① 先补发历史（after_id=0 ⇒ 拿到已有的那一条）
        history = sse.frames(timeout=2.0)
        assert [f["id"] for f in history] == [base_id], history
        assert history[0]["event"] == "message"
        assert history[0]["payload"]["content"] == "流之前的一条"
        assert _subscribers(client) >= 1

        # ② 另一条连接发消息 ⇒ 1 秒内到（不刷新、不轮询）
        started = time.time()
        status, _ = _send(client, ben, amy["handle"], "实时到的一条",
                          conversation_id=conv)
        assert status == 201
        live = sse.frames(timeout=2.0)
        elapsed = time.time() - started
        assert live, "SSE 没有推来新事件"
        assert live[0]["event"] == "message"
        assert live[0]["payload"]["content"] == "实时到的一条"
        assert live[0]["id"] > base_id
        assert elapsed < 1.0, f"实时推送 {elapsed:.2f}s，超过 1s"
        live_id = live[0]["id"]
    finally:
        sse.close()

    # ③ 断开后订阅必须退订（否则连接对象常驻 = 泄漏）
    assert _wait_subscribers(client, 0), "SSE 断开未退订（订阅者泄漏）"

    # ④ 断线重连：用 after_id 补齐 ⇒ 不重复、不丢
    replay = _SSE(http_port, conv, ben["key"], after_id=live_id)
    try:
        assert replay.frames(timeout=1.0) == [], "after_id 之后不该再补发已收到的"
    finally:
        replay.close()
    assert _wait_subscribers(client, 0), "重连的订阅同样要退订"

    status, gap = client.get(f"/conversations/{conv}/events?after_id={base_id}",
                             token=ben["key"])
    assert status == 200
    assert [e["id"] for e in gap["events"]] == [live_id], "补齐不该重复已读过的 id"


def test_stream_without_credentials_is_rejected_before_headers(people, http_port, client):
    amy = people["humans"]["evt-amy"]
    ben = people["humans"]["evt-ben"]
    status, sent = _send(client, amy, ben["handle"], "鉴权用例")
    assert status == 201
    assert _wait_subscribers(client, 0), "前置：此时不该有残留订阅"

    with pytest.raises(urllib.error.HTTPError) as exc:
        urllib.request.urlopen(
            f"{client.base}/api/v1/conversations/{sent['conversation_id']}/stream",
            timeout=10)
    assert exc.value.code == 401
    # 鉴权在发头（更在订阅）之前 ⇒ 被拒的请求一条订阅都不许留下
    assert _subscribers(client) == 0, "鉴权失败不该留下订阅"
