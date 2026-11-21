"""待投堆积的「归属口径」与「无痕清账」回归 · docs/delivery-reliability.md §七
================================================================================

现象（生产实测，2026-10-06）：
  `GET /connections` 把**同一对端**的待投**同时报给两端**：发送方 6 条、
  收件方 7 条；**发送方**重连后**清不掉**，其 `oldest` 随时间**等比增长**
  （实测 ≈ 23.4 天）。

根因（本文件逐条立据）：
  1. **归属口径**把一条待投 DM **同时算给两端**（旧谓词 `aid in channel_id`
     子串命中）。可补投只投**对端**（`sender != aid`）⇒ **发送方**的那份
     **永远清不掉**，`oldest` 就等于「自己最早发出去、对方没收到」的年龄，
     随时间 1:1 增长。
  2. **时效归档只由「收件人重连」触发**（F5 只在 `_ws_replay_pending()` 里跑）
     ⇒ 收件人**永不重连**时，待投既不投也不归档 ⇒ 真·无界滞留。
  3. 子串命中还会**误命中**（`svc:a` 命中 `svc:a2`）。

修复（本文件验收）：
  * **归属口径 ≡ 补投口径**（`_ws_pending_owed_to`）：只欠**收件方**。
  * 补投选取改用 DM 两端**精确解算**（不再子串）。
  * **时效归档改由巡检触发**（判据同 `FLUTE_WS_REPLAY_TTL_HOURS`）⇒ `oldest` 有界。
  * 握手 `connected` 帧携带 **`inbound_cursor`（未确认游标）**。

验收（对应本卡交付要求 1–4）：
  A. 归属只算收件方：发送方 `pending_dm` 必须为 0（旧码会是 1）。
  B. 断连 → 重连 → backlog **被 replay** → 队列**清空**（真实 HTTP + 真实 WS，
     且断言的是**对端**收帧，不是同进程自证同值）。
  C. 子串不误伤：`col:aa` 不得因 `col:aa2` 的待投而被算成欠方。
  D. `oldest` 有界：收件人**从不重连**时，过龄待投由巡检归档 ⇒ `pending_dm` 归零。
  E. 握手携带未确认游标：`connected.data.inbound_cursor` 列出未确认条目。

跑法：``python3 -m pytest tests/test_pending_backlog_ownership.py -x -q``
"""

import itertools
import os
import sqlite3
import subprocess
import sys
import time

import pytest

from conftest import (
    ADMIN_TOKEN_FILE,
    AGENT_A,
    FluteClient,
    REPO_ROOT,
    SERVER_PY,
    _free_port,
)

import flute_ws as ws

pytest.importorskip("websockets")

_seq = itertools.count(1)
_name = itertools.count(1)


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _wait(cond, timeout=8.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _status(db, msg_id):
    row = db.execute(
        "SELECT delivery_status FROM flute_messages WHERE id = ?", (msg_id,)
    ).fetchone()
    return row["delivery_status"] if row else None


def _agent_row(client, agent_id):
    status, data = client.get("/connections?limit=200")
    assert status == 200, data
    for row in data.get("agents", []):
        if row.get("agent_id") == agent_id:
            return row
    return None


def _pending(client, agent_id):
    row = _agent_row(client, agent_id)
    return None if row is None else row["pending_dm"]


def _metrics(client):
    status, data = client.get("/connections")
    assert status == 200, data
    return data["metrics"]


def _frames_for(frames, msg_id):
    return [f for f in frames if isinstance(f, dict) and f.get("id") == msg_id]


def _register_peer(client, admin_token, agent_id, display):
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status in (201, 409), (status, data)
    return data["flute_token"]


def _wait_offline(client, agent_id):
    """等服务端把连接摘掉（`connected` 转 False），避免断连竞态。"""
    assert _wait(lambda: not (_agent_row(client, agent_id) or {}).get("connected")), \
        f"{agent_id} 断连后仍被判为在线"


# ══════════════════════════════════════════════════════════════════════
#  自建隔离实例（把时效阈值压到「秒」级，证明巡检归档真的会跑）
# ══════════════════════════════════════════════════════════════════════

class _Instance:
    def __init__(self, client, ws_url, db_path, admin_token):
        self.client, self.ws_url = client, ws_url
        self.db_path, self.admin_token = db_path, admin_token

    def db(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def register(self, agent_id, display_name):
        status, data = self.client.register(agent_id, display_name, "test",
                                            self.admin_token)
        assert status in (201, 409), (status, data)
        return data.get("flute_token")


@pytest.fixture(scope="module")
def start_server(tmp_path_factory):
    procs, cache = [], {}

    def _start(**overrides):
        key = tuple(sorted(overrides.items()))
        if key in cache:
            return cache[key]
        data_dir = tmp_path_factory.mktemp("flute-retention")
        http_port, ws_port = _free_port(), _free_port()
        env = dict(os.environ)
        env["FLUTE_DATA_DIR"] = str(data_dir)
        env["FLUTE_DELAY_SECONDS"] = "0"
        env["FLUTE_ECHO_WINDOW"] = "0"
        env.pop("PYTHONPATH", None)
        env.update({k: str(v) for k, v in overrides.items()})

        log = open(data_dir / "server.log", "w")
        proc = subprocess.Popen(
            [sys.executable, SERVER_PY, "--host", "127.0.0.1",
             "--port", str(http_port), "--ws-port", str(ws_port)],
            cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, text=True,
        )
        log.close()
        client = FluteClient(f"http://127.0.0.1:{http_port}")
        deadline = time.time() + 20
        while True:
            if proc.poll() is not None:
                out = (data_dir / "server.log").read_text()
                raise RuntimeError(f"isolated Flute exited ({proc.returncode}):\n{out}")
            try:
                if client.get("/agents")[0] == 200:
                    break
            except Exception:
                pass
            if time.time() > deadline:
                proc.kill()
                raise RuntimeError("isolated Flute not ready within 20s")
            time.sleep(0.2)
        with open(ADMIN_TOKEN_FILE) as f:
            token = f.read().strip()
        inst = _Instance(client, f"ws://127.0.0.1:{ws_port}/ws",
                         str(data_dir / "flute.db"), token)
        cache[key] = inst
        procs.append(proc)
        return inst

    yield _start
    for p in procs:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()


# ══════════════════════════════════════════════════════════════════════
#  A · 归属只算收件方（旧码此处会拿到 1 ⇒ 直接红）
# ══════════════════════════════════════════════════════════════════════

def test_backlog_is_owed_only_to_recipient(client, db, admin_token):
    """A：发送方发出、收件方离线的待投 ⇒ **只**算收件方的欠账。

    旧口径把两端都算进来（`aid in channel_id`）—— 这条用例在旧码上
    发送方会读到 `pending_dm == 1`，从而**永远清不掉**（补投不投给发送方）。
    """
    n = next(_name)
    rid, rname = f"own:r{n}", f"归属收件{n}"
    token = _register_peer(client, admin_token, rid, rname)
    assert token

    status, data = client.send(AGENT_A, rname, _content("欠账"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]
    assert _wait(lambda: _status(db, msg_id) == "pending"), _status(db, msg_id)

    assert _pending(client, rid) == 1, "收件方应恰好欠 1 条"
    assert _pending(client, AGENT_A) == 0, \
        "发送方不该被算成欠方（旧子串口径会算成 1 ⇒ 幻影 backlog）"

    row = _agent_row(client, rid)
    assert row["pending_oldest_age_s"] is not None, row
    assert row["pending_oldest_msg_id"] == msg_id, row


# ══════════════════════════════════════════════════════════════════════
#  B · 断连 → 重连 → backlog 被 replay → 队列清空（真实 WS，跨进程）
# ══════════════════════════════════════════════════════════════════════

def test_disconnect_reconnect_replays_backlog_then_queue_clears(client, db, ws_url,
                                                                 admin_token):
    """B：本卡要求 3 的正例 —— 且**不是**同进程同值：

    1. 对端先连上（真 WS）→ 断言连接成立；
    2. **断连**，期间发送方投 2 条 ⇒ 待投（发送方仍为 0 欠账）；
    3. **重连** ⇒ 服务端按未确认游标补投 ⇒ 对端**在本机上收帧**（跨进程证据）；
    4. DB 转 `replayed`，`/connections` 待投**清零**、`oldest` 归 `None`。
    """
    n = next(_name)
    rid, rname = f"rc:r{n}", f"重连收件{n}"
    token = _register_peer(client, admin_token, rid, rname)

    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        first = c.next_frame(timeout=8)
        assert first and first.get("event") == "connected", first
        assert _wait(lambda: (_agent_row(client, rid) or {}).get("connected"))

        # ── 断连（真实 TCP 关闭）
        c.close()
        _wait_offline(client, rid)

        sent = []
        for _ in range(2):
            status, data = client.send(AGENT_A, rname, _content("补投"), "chat")
            assert status == 201, data
            sent.append(data["message_id"])
        assert _wait(lambda: all(_status(db, m) == "pending" for m in sent)), \
            [_status(db, m) for m in sent]
        assert _pending(client, rid) == 2
        assert _pending(client, AGENT_A) == 0, "发送方不该有欠账"

        # ── 重连 ⇒ 补投
        c.connect()
        frames = c.collect(timeout=5)
        got = [f for f in frames
               if isinstance(f, dict) and f.get("id") in sent]
        assert len(got) == 2, f"断连期间的 2 条待投应全部补投，实收 {got}（全部帧 {frames}）"
        assert all(f.get("replayed") is True for f in got), got

        # ── 队列可清空（本卡要求 2）
        assert _wait(lambda: all(_status(db, m) == "replayed" for m in sent)), \
            [_status(db, m) for m in sent]
        assert _wait(lambda: _pending(client, rid) == 0), \
            f"补投后待投未清零：{_agent_row(client, rid)}"
        assert _agent_row(client, rid)["pending_oldest_age_s"] is None
        assert _metrics(client)["pending_dm_total"] == 0

        # ── 不重复：再断一次、再连一次，不得二次补投
        c.close()
        _wait_offline(client, rid)
        c.connect()
        again = c.collect(timeout=3)
        for m in sent:
            assert _frames_for(again, m) == [], f"补投出现重复：{again}"
    finally:
        c.shutdown()


def test_recipient_only_reconnect_clears_its_own_backlog(client, db, ws_url,
                                                         admin_token):
    """B（反例，证明「谁重连清谁」）：发送方反复重连也清不掉对端的欠账。"""
    n = next(_name)
    rid, rname = f"ro:r{n}", f"归属对端{n}"
    token_r = _register_peer(client, admin_token, rid, rname)
    token_a = _register_peer(client, admin_token, f"ro:a{n}", f"归属发送{n}")

    # 发送方连上、断开、再连 —— 全程不碰收件方
    msg_id = None
    a = ws.WsLiveClient(ws_url, token_a)
    try:
        a.connect()
        assert a.next_frame(timeout=8)
        status, data = client.send(f"ro:a{n}", rname, _content("对端欠"), "chat")
        assert status == 201, data
        msg_id = data["message_id"]
        assert _wait(lambda: _status(db, msg_id) == "pending")
        assert _pending(client, rid) == 1

        a.close()
        _wait_offline(client, f"ro:a{n}")
        a.connect()
        assert a.next_frame(timeout=8)
        # 发送方重连：自己 0 欠账、对端欠账原样保留
        assert _wait(lambda: _pending(client, f"ro:a{n}") == 0)
        assert _pending(client, rid) == 1, \
            "发送方重连不该动对端的欠账（这正是旧码的幻影来源）"
    finally:
        a.shutdown()
        if msg_id is not None:
            rc = ws.WsLiveClient(ws_url, token_r)
            try:
                rc.connect()
                rc.collect(timeout=2)
            finally:
                rc.shutdown()
            assert _wait(lambda: _status(db, msg_id) == "replayed"), \
                f"收件方重连后应补投：{_status(db, msg_id)}"


# ══════════════════════════════════════════════════════════════════════
#  C · 子串不误伤（`col:aa` vs `col:aa2`）
# ══════════════════════════════════════════════════════════════════════

def test_substring_peer_is_not_misattributed(client, db, admin_token):
    """C：`col:aa` 不得因「发给 `col:aa2` 的待投」而被算成欠方。

    旧 `channel_id LIKE '%col:aa%'` 会命中 `dm:...:col:aa2` ⇒ 假欠账。
    新口径由 `_dm_participants()` 精确解算两端。
    """
    n = next(_name)
    short, short_name = f"col:a{n}", f"子串甲{n}"
    long_, long_name = f"col:a{n}2", f"子串甲{n}二"
    _register_peer(client, admin_token, short, short_name)
    _register_peer(client, admin_token, long_, long_name)

    status, data = client.send(AGENT_A, long_name, _content("发给长名"), "chat")
    assert status == 201, data
    assert _wait(lambda: _status(db, data["message_id"]) == "pending")

    assert _pending(client, long_) == 1, "真收件方应欠 1 条"
    assert _pending(client, short) == 0, \
        "短 id 不得被子串命中（旧 LIKE 口径会假欠 1 条）"


# ══════════════════════════════════════════════════════════════════════
#  D · `oldest` 有界（收件人**从不**重连，靠巡检归档）
# ══════════════════════════════════════════════════════════════════════

def test_oldest_is_bounded_without_recipient_reconnect(start_server):
    """D：收件人 NEVER 重连 ⇒ 过龄待投由**巡检**归档，`pending_dm` 归零。

    TTL 压到 1.8 秒、巡检 0.3 秒（F6 判据关掉，单证「时效归档」这一条）。
    旧码只在 `_ws_replay_pending()`（收件人重连）里归档 ⇒ 本用例永远红，
    这正是生产 `oldest` ≈ 23.4 天不断增长的机制。
    """
    inst = start_server(FLUTE_WS_REPLAY_TTL_HOURS="0.0005",   # 1.8 秒
                        FLUTE_WS_BACKLOG_MAX_AGE="0",
                        FLUTE_WS_BACKLOG_MAX_COUNT="0",
                        FLUTE_WS_BACKLOG_SWEEP_INTERVAL="0.3")
    assert _metrics(inst.client)["retention_sweep_enabled"] is True

    rid, rname = "ret:r", "时效收件"
    inst.register(AGENT_A, "时效发送")
    inst.register(rid, rname)

    status, data = inst.client.send(AGENT_A, rname, _content("过龄"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]
    conn = inst.db()
    try:
        assert _wait(lambda: _status(conn, msg_id) == "pending")
        assert _pending(inst.client, rid) == 1
        # 无人重连 ⇒ 仍须在有限时间内被巡检归档
        assert _wait(lambda: _status(conn, msg_id) == "expired", timeout=12), \
            f"过龄待投未被巡检归档（{_status(conn, msg_id)}）⇒ oldest 无界"
    finally:
        conn.close()

    assert _wait(lambda: _pending(inst.client, rid) == 0), \
        f"归档后待投未清零：{_agent_row(inst.client, rid)}"
    assert _agent_row(inst.client, rid)["pending_oldest_age_s"] is None


# ══════════════════════════════════════════════════════════════════════
#  E · 握手携带未确认游标
# ══════════════════════════════════════════════════════════════════════

def test_connected_frame_carries_unconfirmed_cursor(client, db, ws_url, admin_token):
    """E：`connected.data.inbound_cursor` 列出「未确认」条目（本卡交付要求 1/4）。"""
    n = next(_name)
    rid, rname = f"cur:r{n}", f"游标收件{n}"
    token = _register_peer(client, admin_token, rid, rname)

    sent = []
    for _ in range(2):
        status, data = client.send(AGENT_A, rname, _content("游标"), "chat")
        assert status == 201, data
        sent.append(data["message_id"])
    assert _wait(lambda: all(_status(db, m) == "pending" for m in sent))

    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        first = c.next_frame(timeout=8, event="connected")
        assert first, "首帧（connected）未到达"
        cur = (first.get("data") or {}).get("inbound_cursor")
        assert cur, f"connected 帧未携带未确认游标：{first}"
        assert cur["unconfirmed_count"] == 2, cur
        assert sorted(cur["unconfirmed_ids"]) == sorted(sent), cur
        assert cur["oldest_unconfirmed_age_s"] is not None, cur

        c.collect(timeout=3)                  # 让补投跑完
        assert _wait(lambda: _pending(client, rid) == 0)

        # 结清后再连：未确认清零、水位推进到已结清的最大 id
        c.close()
        _wait_offline(client, rid)
        c.connect()
        again = c.next_frame(timeout=8, event="connected")
        assert again, "重连后 connected 帧未到达"
        cur2 = (again.get("data") or {}).get("inbound_cursor")
        assert cur2, f"重连 connected 帧未携带游标：{again}"
        assert cur2["unconfirmed_count"] == 0, cur2
        assert cur2["confirmed_max_id"] >= max(sent), cur2
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  F · 「无痕」判据可断言
# ══════════════════════════════════════════════════════════════════════

def test_phantom_clearance_leaves_no_trace(client, db, ws_url, admin_token):
    """F：「无痕」清账**可断言**（本卡交付要求 5）。

    痕的定义（docs/delivery-reliability.md §七·7.5）：
      * 全部消息行 `(id, delivery_status, created_at)` **逐行不变**；
      * 连接层告警表**行数不变**；
      * 未发出任何补投帧。

    幻影清账 = 只改**读侧**归属重算 ⇒ 上面三条**全为真**。
    对照组：**真**清账（收件方重连补投）恰推进 1 行 `pending → replayed`
    —— 那是有意的痕。
    """
    n = next(_name)
    sid, sname = f"tr:s{n}", f"无痕发送{n}"
    rid, rname = f"tr:r{n}", f"无痕收件{n}"
    stoken = _register_peer(client, admin_token, sid, sname)
    rtoken = _register_peer(client, admin_token, rid, rname)

    status, data = client.send(sid, rname, _content("幻影"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]
    assert _wait(lambda: _status(db, msg_id) == "pending")

    def _ledger():
        return [tuple(r) for r in db.execute(
            "SELECT id, delivery_status, created_at FROM flute_messages ORDER BY id")]

    def _alert_rows():
        return db.execute("SELECT COUNT(*) FROM flute_connection_alerts").fetchone()[0]

    def _settle_alerts(quiet=0.5, timeout=6.0):
        """等连接层告警落账稳定（投递是延迟队列异步跑的，别与快照抢跑）。"""
        deadline = time.time() + timeout
        last = _alert_rows()
        while time.time() < deadline:
            time.sleep(quiet)
            cur = _alert_rows()
            if cur == last:
                return cur
            last = cur
        return last

    before, alerts_before = _ledger(), _settle_alerts()

    # 反复读归属面 + 发送方反复重连（旧码正是在这里留下一个清不掉的幻影数字）
    for _ in range(3):
        assert client.get("/connections")[0] == 200
    c = ws.WsLiveClient(ws_url, stoken)
    try:
        c.connect()
        assert c.next_frame(timeout=8, event="connected")
        c.close()
        _wait_offline(client, sid)
        c.connect()
        assert c.next_frame(timeout=8, event="connected")
        frames = c.collect(timeout=2)
        assert _frames_for(frames, msg_id) == [], \
            f"发送方不该收到本欠账的补投帧：{frames}"
    finally:
        c.shutdown()

    after, alerts_after = _ledger(), _alert_rows()
    assert after == before, "幻影清账动了库 —— 按 §七·7.5「无痕」判据应为零痕"
    assert alerts_after == alerts_before, "幻影清账落了告警行 —— 应为零痕"
    assert _pending(client, sid) == 0, "发送方不该被算成欠方"
    assert _pending(client, rid) == 1, "真欠账必须原样保留"

    # 对照组：真清账（收件方重连）恰推进 1 行
    rc = ws.WsLiveClient(ws_url, rtoken)
    try:
        rc.connect()
        rc.collect(timeout=3)
    finally:
        rc.shutdown()
    assert _wait(lambda: _status(db, msg_id) == "replayed"), _status(db, msg_id)
    after2 = _ledger()
    changed = [(a, b) for a, b in zip(before, after2) if a != b]
    assert len(changed) == 1 and changed[0][1][1] == "replayed", \
        f"真清账应恰好推进 1 行 pending→replayed：{changed}"
    assert _wait(lambda: _pending(client, rid) == 0)
