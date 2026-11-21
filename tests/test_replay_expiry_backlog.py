"""投递语义 · delivery semantics（P1 · F5 补投时效 / F6 待投堆积告警）
================================================================================

设计依据：`docs/design/message-reliability.md` 附录「投递链路可靠性修复要求」：

  * **F5 补投须有「时效判断」** —— 超过 N 小时（默认 1 小时）的待投消息
    **不再补投，改为归档**（新状态 `expired`）
  * **F6 待投堆积告警** —— 滞留 > 30 分钟 **或** 条数 > 5 ⇒ **告警**

验收（对应卡片 1–4 / 6）：

  1. 失效不投 —— 2 小时前的待投 ⇒ **不补投、标 `expired`**（贴 DB 前后对照）
  2. 正常仍投 —— 新鲜待投（< 1 小时）⇒ **照常补投**（既有 replay 主体逐字未变）
  3. 阈值可配 —— 旋钮经 `/connections` 可读；置 0 即**整层摘除**（回归接线前行为）
  4. 堆积告警 —— 滞留超阈值 **或** 条数超阈值 ⇒ 有 `pending_backlog` 告警
  6. 不回归 —— 联网即投 / 新鲜补投 / 既有告警口径都不变

全部走**真实 HTTP + 真实 WS**：默认用例用 conftest 的隔离实例；F5 摘除 / F6 判据
拆解用本文件自建的**另外两个隔离实例**（各自随机端口 + 临时数据目录），
绝不碰生产服务。

跑法：``python3 -m pytest tests/test_replay_expiry_backlog.py -x -q``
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
_fresh = itertools.count(1)

#: 造一条「两小时前」的待投消息（越过默认 1 小时时效）
STALE_SQL = "UPDATE flute_messages SET created_at = datetime('now','localtime','-2 hours') WHERE id = ?"


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _status(db, msg_id):
    row = db.execute(
        "SELECT delivery_status FROM flute_messages WHERE id = ?", (msg_id,)
    ).fetchone()
    return row["delivery_status"] if row else None


def _wait(cond, timeout=6.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _frames_for(frames, msg_id):
    return [f for f in frames if isinstance(f, dict) and f.get("id") == msg_id]


def _backdate(conn, msg_id, sql=STALE_SQL):
    conn.execute(sql, (msg_id,))
    conn.commit()


def _alerts(client, agent_id, event=""):
    """读 `/connections` 的 alerts 段，按 agent / event 过滤。"""
    status, data = client.get("/connections?limit=200")
    assert status == 200, data
    return [
        row for row in data.get("alerts", [])
        if row.get("agent_id") == agent_id and (not event or row.get("event") == event)
    ]


def _knobs(client):
    status, data = client.get("/connections")
    assert status == 200, data
    return data["knobs"]


@pytest.fixture
def peer(client, admin_token):
    """注册一个接收方：``(agent_id, display_name, token)``。"""
    n = next(_fresh)
    agent_id = f"ttl:{n}"
    display = f"时效对端{n}"
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status == 201, data
    return agent_id, display, data["flute_token"]


def _offline_send(client, agent_id, display):
    """对端**离线**时投递 ⇒ 消息保留待投（F1），返回 msg_id。"""
    status, data = client.send(AGENT_A, display, _content("离线"), "chat")
    assert status == 201, data
    return data["message_id"]


# ══════════════════════════════════════════════════════════════════════
#  自建隔离实例（把开关调到「可观测」的量级，或把 F5 整层摘除）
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
        status, data = self.client.register(agent_id, display_name, "test", self.admin_token)
        assert status in (201, 409), (status, data)
        return data.get("flute_token")


@pytest.fixture(scope="module")
def start_server(tmp_path_factory):
    """按 env 差异启动（并缓存）隔离实例；模块结束统一收尾。"""
    procs, cache = [], {}

    def _start(**overrides):
        key = tuple(sorted(overrides.items()))
        if key in cache:
            return cache[key]
        data_dir = tmp_path_factory.mktemp("flute-p1")
        http_port, ws_port = _free_port(), _free_port()
        env = dict(os.environ)
        env["FLUTE_DATA_DIR"] = str(data_dir)
        env["FLUTE_DELAY_SECONDS"] = "0"
        env["FLUTE_ECHO_WINDOW"] = "0"
        env.pop("PYTHONPATH", None)
        env.update({k: str(v) for k, v in overrides.items()})

        proc = subprocess.Popen(
            [sys.executable, SERVER_PY, "--host", "127.0.0.1",
             "--port", str(http_port), "--ws-port", str(ws_port)],
            cwd=REPO_ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        client = FluteClient(f"http://127.0.0.1:{http_port}")
        deadline = time.time() + 20
        while True:
            if proc.poll() is not None:
                out = proc.stdout.read() if proc.stdout else ""
                raise RuntimeError(f"isolated Flute exited early ({proc.returncode}):\n{out}")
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


@pytest.fixture(scope="module")
def ttl_off(start_server):
    """F5 摘除（`FLUTE_WS_REPLAY_TTL_HOURS=0`）+ F6 只留**时效判据**。

    F6 的条数判据关掉（=0），时效判据压到 1 秒，便于用「一条两小时前的待投」
    单独证明「滞留超阈值 ⇒ 告警」这条判据本身。
    """
    return start_server(FLUTE_WS_REPLAY_TTL_HOURS="0",
                        FLUTE_WS_BACKLOG_MAX_AGE="1",
                        FLUTE_WS_BACKLOG_MAX_COUNT="0",
                        FLUTE_WS_BACKLOG_SWEEP_INTERVAL="0.3",
                        FLUTE_WS_BACKLOG_ALERT_COOLDOWN="1")


@pytest.fixture(scope="module")
def backlog_count_only(start_server):
    """F6 只留**条数判据**（时效判据关掉）：> 2 条即告警，巡检 0.3s。"""
    return start_server(FLUTE_WS_BACKLOG_MAX_AGE="0",
                        FLUTE_WS_BACKLOG_MAX_COUNT="2",
                        FLUTE_WS_BACKLOG_SWEEP_INTERVAL="0.3",
                        FLUTE_WS_BACKLOG_ALERT_COOLDOWN="1")


@pytest.fixture(scope="module")
def late_live_copy(start_server):
    """F5 摘除 + **放大延迟投递窗口**：让 delayed-worker 的入队必然落在重连剪枝之后。

    生产上同一时序来自一个**单线程** ``_delayed_worker`` 的调度延迟（2 vCPU
    机器上跑满整个套件时被观察到）；把窗口放大只是把「偶发」变「必现」，
    时序关系与生产同构 —— 用例才能稳定判定，而不是再赌一次概率。
    """
    return start_server(FLUTE_WS_REPLAY_TTL_HOURS="0",
                        FLUTE_DELAY_SECONDS="0.6")


# ══════════════════════════════════════════════════════════════════════
#  验收 1 · 失效不投（默认实例：TTL = 1 小时）
# ══════════════════════════════════════════════════════════════════════

def test_stale_pending_is_archived_not_replayed(client, db, peer, ws_url):
    """验收 1：**两小时前**的待投消息 ⇒ 重连后**不补投**，状态 `expired`。

    复刻事故现场：agent 断连期间投递的消息一直 pending，两日后重连被补投 ⇒
    接收方误以为要处理。这里把 created_at 拨回 2 小时（越过默认 1 小时时效），
    重连后必须**一个字节都不发**，且 DB 从 pending 变 expired（前后对照）。
    """
    agent_id, display, token = peer
    msg_id = _offline_send(client, agent_id, display)
    assert _wait(lambda: _status(db, msg_id) == "pending"), _status(db, msg_id)

    _backdate(db, msg_id)  # ⇒ 两小时前的待投
    assert db.execute("SELECT created_at FROM flute_messages WHERE id = ?",
                      (msg_id,)).fetchone()["created_at"] is not None

    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None, "首帧（connected）未到达"
        frames = c.collect(timeout=3)
        assert _frames_for(frames, msg_id) == [], \
            f"失效消息被补投了（F5 未生效）：{frames}"
        assert _wait(lambda: _status(db, msg_id) == "expired"), \
            f"失效消息未归档为 expired（{_status(db, msg_id)}）"

        # 再等一会儿：常驻队列里的那份残留也不得漏出来
        again = c.collect(timeout=2)
        assert _frames_for(again, msg_id) == [], f"失效消息从常驻队列漏出：{again}"

        # 通道本身仍然可用（承接下面的「正常仍投」）
        status, data = client.send(AGENT_A, display, _content("归档后在线"), "chat")
        assert status == 201, data
        live_id = data["message_id"]
        frames = c.collect(timeout=5)
        assert _frames_for(frames, live_id), f"归档后正常投递受影响：{frames}"
        assert _wait(lambda: _status(db, live_id) == "delivered")
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  验收 2 + 6 · 新鲜待投照常补投（既有 replay 主体逐字未变）
# ══════════════════════════════════════════════════════════════════════

def test_fresh_pending_is_still_replayed(client, db, peer, ws_url):
    """验收 2：新鲜待投（< 1 小时）⇒ **照常补投一次、带 replayed 标记、不重复**。"""
    agent_id, display, token = peer
    msg_id = _offline_send(client, agent_id, display)
    assert _wait(lambda: _status(db, msg_id) == "pending")

    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        frames = c.collect(timeout=3)
        hits = _frames_for(frames, msg_id)
        assert len(hits) == 1, f"新鲜待投应恰好补投一次：{hits}（全部帧 {frames}）"
        assert hits[0].get("replayed") is True, "补投帧应带 replayed 标记"
        assert _wait(lambda: _status(db, msg_id) == "replayed"), _status(db, msg_id)
        assert _frames_for(c.collect(timeout=2), msg_id) == [], "出现重复补投"
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  验收 3 · 阈值可配（旋钮可读 + 置 0 即摘除）
# ══════════════════════════════════════════════════════════════════════

def test_p1_knobs_expose_defaults(client):
    """验收 3：默认实例的旋钮**可读且为设计值**（1 小时 / 30 分钟 / 5 条）。"""
    knobs = _knobs(client)
    assert knobs["replay_ttl_hours"] == 1, knobs
    assert knobs["replay_ttl_enabled"] is True, knobs
    assert knobs["backlog_max_age"] == 1800, knobs          # 30 分钟
    assert knobs["backlog_max_count"] == 5, knobs
    assert knobs["backlog_sweep_interval"] > 0, knobs


def test_replay_ttl_zero_removes_the_layer(ttl_off):
    """验收 3：`FLUTE_WS_REPLAY_TTL_HOURS=0` ⇒ F5 **整层摘除**（回到接线前：一律补投）。"""
    inst = ttl_off
    assert _knobs(inst.client)["replay_ttl_enabled"] is False

    agent_id, display = "p1:ttl-a", "时效摘除对端"
    inst.register("p1:ttl-sender", "时效摘除发送方")
    token = inst.register(agent_id, display)
    assert token, "隔离实例未返回 token"

    status, data = inst.client.send("p1:ttl-sender", display, _content("旧待投"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]

    conn = inst.db()
    try:
        assert _wait(lambda: _status(conn, msg_id) == "pending")
        _backdate(conn, msg_id)      # 两小时前 —— 默认实例里会被归档为 expired
    finally:
        conn.close()

    c = ws.WsLiveClient(inst.ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        frames = c.collect(timeout=3)
        assert len(_frames_for(frames, msg_id)) == 1, \
            f"F5 已摘除，旧待投应照常补投：{frames}"
    finally:
        c.shutdown()


def test_late_live_copy_is_not_delivered_twice(late_live_copy):
    """离线 DM 在重连后**只投一次** —— 即使「实时候选副本」比重连剪枝更晚入队。

    复刻公开前全量套件里的偶发 ``assert 2 == 1``：同一条消息（同一个 ``id``）在
    WS 上收到两帧 ——

      * 一帧走**补投**（``replayed: True``，``created_at`` 是拨回后的旧值）；
      * 一帧是**实时候选副本**（带 ``dm`` / ``to`` / ``type``、``created_at`` 为原值）
        —— 它由 ``_delayed_worker`` 入队到常驻队列，被泵发出。

    机制：消息落库 pending 后进常驻队列；收件方重连时补投把它置 ``replayed``、
    剪枝 ``_ws_prune_agent_queue`` 清掉队列残留 —— 但剪枝**只在重连时跑一次**。
    只要 delayed-worker 的入队落在剪枝**之后**（生产 = 单线程被调度延迟），这份
    残留就躲过剪枝、被泵再发一次。本用例把投递延迟窗口放大使该时序必现。

    收口后：泵在每次投递前复核 DB 状态（判据与剪枝同源），残留副本一律不发。
    """
    inst = late_live_copy
    sender, recv, display = "p1:dup-sender", "p1:dup-recv", "迟到副本对端"
    inst.register(sender, "迟到副本发送方")
    token = inst.register(recv, display)
    assert token, "隔离实例未返回 token"

    status, data = inst.client.send(sender, display, _content("迟到副本"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]

    conn = inst.db()
    try:
        assert _wait(lambda: _status(conn, msg_id) == "pending")
        _backdate(conn, msg_id)      # 两小时前；F5 已摘除 ⇒ 照常补投
    finally:
        conn.close()

    # 在延迟窗口内立即重连：补投先跑完，实时候选副本稍后才入队。
    c = ws.WsLiveClient(inst.ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        frames = c.collect(timeout=2.5)      # 覆盖整个投递延迟窗口，收得下「迟到」那份
        hits = _frames_for(frames, msg_id)
        assert len(hits) == 1, f"同一 msg_id 应恰好一帧（不得补投 + 实时双发）：{hits}"
        assert hits[0].get("replayed") is True, f"该条应走补投帧：{hits}"
        assert _frames_for(c.collect(timeout=2), msg_id) == [], "出现重复投递"
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  验收 4 · 待投堆积告警（两条判据分别证明）
# ══════════════════════════════════════════════════════════════════════

def test_backlog_alert_fires_on_age(ttl_off):
    """验收 4a：**滞留超阈值** ⇒ 告警（条数判据已在实例上关掉 ⇒ 只能是时效判据）。

    只投一条：条数不可能触发；把 created_at 拨回 2 小时 ⇒ 超出 1 秒阈值 ⇒
    巡检线程必须落下一条 `pending_backlog` 告警。
    """
    inst = ttl_off
    agent_id, display = "p1:age-a", "堆积时效对端"
    sender = "p1:age-sender"
    inst.register(sender, "堆积时效发送方")
    inst.register(agent_id, display)

    status, data = inst.client.send(sender, display, _content("滞留"), "chat")
    assert status == 201, data
    msg_id = data["message_id"]
    conn = inst.db()
    try:
        assert _wait(lambda: _status(conn, msg_id) == "pending")
        _backdate(conn, msg_id)
    finally:
        conn.close()

    assert _wait(lambda: _alerts(inst.client, agent_id, "pending_backlog"), timeout=10), \
        "滞留超阈值却没有 pending_backlog 告警"
    row = _alerts(inst.client, agent_id, "pending_backlog")[0]
    assert row["level"] == "ERROR", row
    assert "oldest=" in row["detail"], f"告警未说明时效判据：{row}"
    assert "count=" not in row["detail"], f"条数判据应在该实例上关闭：{row}"


def test_backlog_alert_fires_on_count(backlog_count_only):
    """验收 4b：**条数超阈值** ⇒ 告警（时效判据已在实例上关掉 ⇒ 只能是条数判据）。"""
    inst = backlog_count_only
    agent_id, display = "p1:cnt-a", "堆积条数对端"
    sender = "p1:cnt-sender"
    inst.register(sender, "堆积条数发送方")
    inst.register(agent_id, display)

    for _ in range(3):      # > 2 条
        status, data = inst.client.send(sender, display, _content("堆"), "chat")
        assert status == 201, data

    assert _wait(lambda: _alerts(inst.client, agent_id, "pending_backlog"), timeout=10), \
        "条数超阈值却没有 pending_backlog 告警"
    row = _alerts(inst.client, agent_id, "pending_backlog")[0]
    assert row["level"] == "ERROR", row
    assert "count=" in row["detail"], f"告警未说明条数判据：{row}"
    assert "oldest=" not in row["detail"], f"时效判据应在该实例上关闭：{row}"


# ══════════════════════════════════════════════════════════════════════
#  验收 6 · 不回归（正常投递 / 既有告警口径）
# ══════════════════════════════════════════════════════════════════════

def test_normal_delivery_produces_no_backlog_alert(client, db, peer, ws_url):
    """不回归：联网即投的消息**不会**被算成堆积（不该凭空多出告警）。"""
    agent_id, display, token = peer
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        sent = []
        for _ in range(3):
            status, data = client.send(AGENT_A, display, _content("在线"), "chat")
            assert status == 201, data
            sent.append(data["message_id"])
            assert c.next_frame(timeout=8) is not None
        assert _wait(lambda: all(_status(db, i) == "delivered" for i in sent)), \
            [_status(db, i) for i in sent]
        assert _alerts(client, agent_id, "pending_backlog") == [], \
            "正常投递不该产生堆积告警"
    finally:
        c.shutdown()
