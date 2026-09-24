"""连接层可靠性 · connection-layer reliability（P0 · F1–F4）
================================================================================

设计依据：`docs/design/message-reliability.md` 附录「投递链路可靠性修复要求」
（2026-09-24 实测：某 agent 入站通道静默失效 ~1.5h，牧笛侧 `NO QUEUE` 静默丢消息）。

本文件只测**连接层**四条修复要求，全部走真实 HTTP + 真实 WS（夹具自带隔离实例：
随机空闲端口 + 临时数据目录，绝不碰生产服务）：

  * F1 队列随 agent 常驻 ⇒ **断连不丢**：连接不在时消息**保留待投**
  * F2 推送失败不得静默丢弃 ⇒ **保留待投 ＋ ERROR 告警留痕**
  * F3 心跳参数（`websockets.serve(ping_interval/ping_timeout)`）显式可配
  * F4 双向健康检查 ⇒ 客户端发 `{"event":"ping"}`、服务端回 `pong`

不回归：既有投递路径（连通即投 ⇒ delivered）与既有补投（replay）逐字不变的
正向断言也放在这里（`test_connected_delivery_unchanged`）。

跑法：``python3 -m pytest tests/test_connection_reliability.py -x -q``
"""

import itertools
import time

import pytest

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B

import flute_ws as ws

pytest.importorskip("websockets")

_seq = itertools.count(1)
_fresh = itertools.count(1)


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


@pytest.fixture
def peer(client, admin_token):
    """造一个「常驻连接」的接收方：返回 ``(agent_id, display_name, token)``。"""
    n = next(_fresh)
    agent_id = f"relay:{n}"
    display = f"可靠性对端{n}"
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status == 201, data
    return agent_id, display, data["flute_token"]


def _alerts(client, agent_id, event=""):
    """读连接层告警（/api/v1/connections 的 alerts 段），按 agent / event 过滤。"""
    status, data = client.get("/connections?limit=200")
    assert status == 200, data
    out = []
    for row in data.get("alerts", []):
        if row.get("agent_id") != agent_id:
            continue
        if event and row.get("event") != event:
            continue
        out.append(row)
    return out


def _conn_row(client, agent_id):
    status, data = client.get("/connections?limit=50")
    assert status == 200, data
    for row in data.get("agents", []):
        if row.get("agent_id") == agent_id:
            return row
    return None


def _status(db, msg_id):
    row = db.execute(
        "SELECT delivery_status FROM flute_messages WHERE id = ?", (msg_id,)
    ).fetchone()
    return row["delivery_status"] if row else None


def _wait(cond, timeout=6.0, interval=0.1):
    """轮询等待条件成立（服务端的「连接已摘掉 / 泵已退出」是异步的）。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _frames_for(frames, msg_id):
    """从收到的帧里挑出投递这条 msg_id 的（补投帧带 ``replayed``）。"""
    hits = []
    for f in frames:
        if isinstance(f, dict) and f.get("id") == msg_id:
            hits.append(f)
    return hits


# ══════════════════════════════════════════════════════════════════════
#  F1 · 队列常驻 ⇒ 断连不丢  /  F2 · 不静默  /  验收 2 · 重连即可用
# ══════════════════════════════════════════════════════════════════════

def test_offline_message_is_retained_then_delivered_once(client, db, peer, ws_url):
    """验收 1+2+3：断连 ⇒ 保留待投 ＋ 告警；重连 ⇒ 补投一次、不重复。

    对「投递时无活动连接」这条路径做完整闭环断言：
      ① 断开后消息 **仍是 pending**（不丢）
      ② 落了一条 `no_connection` 的 **ERROR 告警**（不静默）
      ③ 消息躺在**常驻队列**里（连接不在了，队列还在）
      ④ 重连 ⇒ 收到 **恰好一次**
      ⑤ 重连后**不再出现 `NO QUEUE`**（本次投递有连接、走正常路径）
    """
    agent_id, display, token = peer

    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None, "首帧（connected）未到达"
        # 等连接被服务端登记（投递前的「连接状态」检查靠它）
        assert _wait(lambda: (_conn_row(client, agent_id) or {}).get("connected")), \
            "服务端未登记连接"
        # 正常投递路径（不回归基线）：连通 ⇒ 立刻 delivered
        status, data = client.send(AGENT_A, display, _content("在线"), "chat")
        assert status == 201, data
        online_id = data["message_id"]
        assert c.next_frame(timeout=8) is not None, "在线消息未送达"
        assert _wait(lambda: _status(db, online_id) == "delivered"), \
            f"在线消息未标记 delivered（{_status(db, online_id)}）"

        # ── 断开（客户端主动关；服务端走 finally：摘连接、**保队列**）──
        c.close()
        assert _wait(lambda: not (_conn_row(client, agent_id) or {}).get("connected")), \
            "服务端仍认为连接在线（finally 未摘连接）"

        # ── 断连期间投递 ──
        status, data = client.send(AGENT_A, display, _content("离线"), "chat")
        assert status == 201, data
        offline_id = data["message_id"]

        assert _wait(lambda: _alerts(client, agent_id, "no_connection")), \
            "投递时无连接却没有告警（F2 违规：静默丢弃）"
        assert _wait(lambda: _status(db, offline_id) == "pending"), \
            f"离线消息没有保留待投（status={_status(db, offline_id)}）"
        row = _conn_row(client, agent_id)
        assert row is not None and row["queue_resident"] is True, \
            "常驻队列未登记（F1：队列应挂在 agent 上）"
        assert row["queue_depth"] >= 1, f"常驻队列里没有待投消息：{row}"
        assert row["connected"] is False

        # ── 重连：补投一次、不重复 ──
        c.connect()
        first = c.next_frame(timeout=8)
        assert first is not None
        frames = c.collect(timeout=3)
        hits = _frames_for(frames, offline_id)
        assert len(hits) == 1, f"重连后应恰好收到一次，实际 {len(hits)} 次：{frames}"
        assert hits[0].get("replayed") is True, "补投帧应带 replayed 标记"
        assert _wait(lambda: _status(db, offline_id) == "replayed"), \
            f"补投后状态应为 replayed（{_status(db, offline_id)}）"

        # 再等一会儿，确认常驻队列里的残留没有造成第二次投递
        again = c.collect(timeout=2)
        assert _frames_for(again, offline_id) == [], f"出现了重复投递：{again}"

        # ── 重连即可用：连接在线时投递走正常路径，且不再有新的 no_connection ──
        before = len(_alerts(client, agent_id, "no_connection"))
        status, data = client.send(AGENT_A, display, _content("重连后"), "chat")
        assert status == 201, data
        after_id = data["message_id"]
        frames = c.collect(timeout=5)
        assert _frames_for(frames, after_id), f"重连后未能立即收到消息：{frames}"
        assert _wait(lambda: _status(db, after_id) == "delivered"), \
            f"重连后投递未走正常路径（{_status(db, after_id)}）"
        assert len(_alerts(client, agent_id, "no_connection")) == before, \
            "重连后仍报 no_connection（重连即可用未成立）"
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  F2 · 推送**中途**失败（连接在、但对端已死）
# ══════════════════════════════════════════════════════════════════════

def test_push_failure_is_not_silently_dropped(client, db, peer, ws_url):
    """F2：推送失败（或连接未及摘除就已死）⇒ 消息**保留待投 ＋ 告警**。

    构造：客户端不握手直接掐断 TCP（`close_abruptly`），随即投递 —— 服务端可能
    ① 已摘连接 ⇒ `no_connection`；② 还没摘 ⇒ 入队、泵发送失败 ⇒ `push_failed`。
    两条路径都**必须**满足「消息不丢 + 有 ERROR 告警」，故断言对两者都成立；
    并且重连后**恰好一次**送达。
    """
    agent_id, display, token = peer
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        assert _wait(lambda: (_conn_row(client, agent_id) or {}).get("connected"))

        c.close_abruptly()  # 链路静默消失（无 FIN 语义的被动关闭）
        status, data = client.send(AGENT_A, display, _content("推送失败"), "chat")
        assert status == 201, data
        msg_id = data["message_id"]

        assert _wait(lambda: _alerts(client, agent_id), timeout=8), \
            "投递异常却没有留下任何连接层告警（静默丢弃）"
        events = {a["event"] for a in _alerts(client, agent_id)}
        assert events & {"push_failed", "no_connection"}, f"告警事件不匹配：{events}"
        assert all(a["level"] == "ERROR" for a in _alerts(client, agent_id)), \
            "连接层告警应为 ERROR 级"
        assert _status(db, msg_id) != "delivered", \
            "推送失败的消息不得标记为已送达"

        # 重连后只补投一次
        c.connect()
        assert c.next_frame(timeout=8) is not None
        frames = c.collect(timeout=3)
        assert len(_frames_for(frames, msg_id)) == 1, f"补投次数不为 1：{frames}"
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  F3 · 心跳参数可配（连接不该无故被判死）
# ══════════════════════════════════════════════════════════════════════

def test_heartbeat_knobs_are_declared_and_configurable(client):
    """F3：心跳间隔／超时阈值**显式声明**（不吃库默认 20s/20s）且可配。

    接线前：`websockets.serve(...)` 没传 `ping_interval/ping_timeout` ⇒ 吃库默认
    （20/20）。客户端事件循环被一次长回调占住 >20s 就会被服务端判死 ——
    实测就是这样断开了一条「客户端其实还活着」的连接。
    """
    status, data = client.get("/connections")
    assert status == 200, data
    knobs = data["knobs"]
    assert knobs["ping_interval"] > 0 and knobs["ping_timeout"] > 0, knobs
    assert knobs["ping_timeout"] > 20, (
        f"超时阈值不得回到库默认 20s（实测误判来源）：{knobs}"
    )
    assert knobs["ping_interval"] < knobs["ping_timeout"], (
        f"间隔应短于超时，否则永远等不到 pong：{knobs}"
    )


# ══════════════════════════════════════════════════════════════════════
#  F4 · 双向健康检查（客户端发 ping，服务端回 pong）
# ══════════════════════════════════════════════════════════════════════

def test_connected_frame_declares_health_capability(client, peer, ws_url):
    """F4：`connected` 帧声明健康检查能力（老客户端只读它认识的键 ⇒ 行为不变）。"""
    agent_id, display, token = peer
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        first = c.next_frame(timeout=8)
        assert first is not None and first.get("event") == "connected", first
        health = (first.get("data") or {}).get("connection_health")
        assert health, f"connected 帧未声明 connection_health：{first}"
        assert health["ping_event"] == "ping" and health["pong_event"] == "pong"
        assert health["queue_resident"] is True
    finally:
        c.shutdown()


def test_ping_gets_pong(client, peer, ws_url):
    """F4：客户端定期发 `{"event":"ping"}` ⇒ 服务端回 `{"event":"pong"}`。

    这是客户端**自知失联**的凭据：收不到 pong ⇒ 判定链路已死 ⇒ 主动断开重连
    （客户端侧看门狗见 shepherd-flow `flute_adapter._ws_health_watchdog`）。
    """
    agent_id, display, token = peer
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        c.drain()
        c.send_json({"event": "ping"})
        pong = c.next_frame(timeout=5, event="pong")
        assert pong is not None, "发 ping 未收到 pong（双向健康检查未接通）"
        assert pong["data"]["agent_id"] == agent_id
    finally:
        c.shutdown()


# ══════════════════════════════════════════════════════════════════════
#  不回归 · 正常投递路径逐字不变
# ══════════════════════════════════════════════════════════════════════

def test_connected_delivery_unchanged(client, db, peer, ws_url):
    """不回归：连通即投 ⇒ 队列无残留、DB 标 delivered、无连接层告警。"""
    agent_id, display, token = peer
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None
        assert _wait(lambda: (_conn_row(client, agent_id) or {}).get("connected"))

        ids = []
        for _ in range(3):
            status, data = client.send(AGENT_A, display, _content("连通"), "chat")
            assert status == 201, data
            ids.append(data["message_id"])
            assert c.next_frame(timeout=8) is not None

        assert _wait(lambda: all(_status(db, i) == "delivered" for i in ids)), \
            [_status(db, i) for i in ids]
        row = _conn_row(client, agent_id)
        assert row["queue_depth"] == 0, f"正常投递后队列不应有残留：{row}"
        assert _alerts(client, agent_id) == [], \
            f"正常投递不该产生连接层告警：{_alerts(client, agent_id)}"
    finally:
        c.shutdown()
