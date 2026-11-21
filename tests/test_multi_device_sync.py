"""多设备 + 游标同步 + delivered/read 回执 + 离线持久队列（P2 验收）

对应多设备同步（P2）的验收项，全部走**真实 HTTP + 真实 WS**（conftest 的隔离实例）：

  1. 同一账号两台设备同时在线，都收到新消息；关掉一台，另一台不受影响
  2. 设备 A 上报 read 后，设备 B 看到的会话未读数归零（账号级已读）
  3. 断网重连后按游标补齐：seq 连续、无重复、无遗漏（含「补发期间到达的新消息」）
  4. **真进程重启**：队列里的消息仍能投递（不是单测，是起一个服务、杀掉、再起）
  5. 老客户端（不带 device_id）连接与收发行为与改前一致（固定 legacy 设备、
     同账号只保留一条连接）

真源：Obsidian「牧笛统一通信模型 v0.1」§4 / §6 / §7。

跑法：``python3 -m pytest tests/test_multi_device_sync.py -x -q``
"""

import itertools
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

import pytest

from conftest import FluteClient, REPO_ROOT, SERVER_PY, AGENT_A, NAME_A

import accounts
import flute_ws as ws

pytest.importorskip("websockets")

_seq = itertools.count(1)
_fresh = itertools.count(1)


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _msg_id() -> str:
    return "P2" + uuid.uuid4().hex.upper()[:22]


def _wait(cond, timeout=6.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _frames_with(frames, **match):
    """从收到的帧里挑出满足键值匹配的（裸消息帧 / 事件帧都能比）。"""
    out = []
    for f in frames:
        if isinstance(f, dict) and all(f.get(k) == v for k, v in match.items()):
            out.append(f)
    return out


def _seqs(frames, conv_id=""):
    """帧里的 (conversation_id, seq) 列表（按到达顺序）。"""
    out = []
    for f in frames:
        if not isinstance(f, dict) or f.get("seq") is None:
            continue
        if conv_id and f.get("unified_conv_id") != conv_id:
            continue
        out.append((f.get("unified_conv_id"), int(f["seq"])))
    return out


# ══════════════════════════════════════════════════════════════════
#  身份 fixture：一个人（device_key，可多设备）+ 一个 agent（agent_key）
# ══════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def p2_ids(flute, admin_token):
    client, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    human = None
    try:
        try:
            hm = accounts.create_human_account(
                handle="p2-amy", display_name="P2 阿米", conn=conn)
            key = accounts.issue_device_key(hm["uid"], label="p2-test", conn=conn)
            human = {"uid": hm["uid"], "handle": "p2-amy", "key": key}
        except sqlite3.IntegrityError:          # 同 session 重跑：复用既有账号
            row = conn.execute(
                "SELECT * FROM accounts WHERE handle = 'p2-amy'").fetchone()
            key = accounts.issue_device_key(row["uid"], label="p2-test-2", conn=conn)
            human = {"uid": row["uid"], "handle": "p2-amy", "key": key}
    finally:
        conn.close()

    n = next(_fresh)
    handle = f"p2-agent-{n}"
    status, body = client.post(
        "/agents", {"handle": handle, "display_name": f"P2 对端{n}", "framework": "test"},
        token=admin_token)
    assert status == 201, (status, body)
    agent = {"uid": body["uid"], "handle": handle, "key": body["agent_key"]}
    return {"human": human, "agent": agent}


def _send(client, sender, to, content, *, msg_type="chat", extra=None):
    body = {"to": to, "content": content, "msg_id": _msg_id(), "msg_type": msg_type}
    if extra:
        body.update(extra)
    status, data = client.post("/messages", body, token=sender["key"])
    assert status == 201, (status, data)
    return data


def _conversation(client, who, conv_id):
    status, data = client.get(f"/conversations/{conv_id}", token=who["key"])
    assert status == 200, (status, data)
    return data


# ══════════════════════════════════════════════════════════════════
#  1. 多设备 fanout：两台设备都收到；关掉一台不影响另一台
# ══════════════════════════════════════════════════════════════════

def test_two_devices_both_receive_and_one_close_does_not_affect_the_other(
        client, db, p2_ids, ws_url):
    amy, agent = p2_ids["human"], p2_ids["agent"]
    d1 = ws.WsLiveClient(ws_url, amy["key"], device_id="amy-phone")
    d2 = ws.WsLiveClient(ws_url, amy["key"], device_id="amy-laptop")
    try:
        d1.connect()
        d2.connect()
        for c in (d1, d2):
            first = c.next_frame(timeout=8)
            assert first is not None and first.get("event") == "connected", first
            assert first["data"]["device_id"] == c.device_id
            assert first["data"]["legacy_device"] is False
        d1.drain()
        d2.drain()

        sent = _send(client, agent, amy["handle"], _content("双设备"))
        got1 = [f for f in d1.collect(timeout=5) if f.get("id") == sent["message_id"]]
        got2 = [f for f in d2.collect(timeout=5) if f.get("id") == sent["message_id"]]
        assert len(got1) == 1 and len(got2) == 1, (got1, got2)
        assert got1[0]["seq"] == sent["seq"] == got2[0]["seq"]
        # 两台设备都收到 ⇒ 账号级 delivered、队列清空
        assert _wait(lambda: db.execute(
            "SELECT COUNT(*) AS n FROM pending_deliveries WHERE uid = ?",
            (amy["uid"],)).fetchone()["n"] == 0)

        # ── 关掉一台，另一台不受影响 ──
        d1.close()
        d1.shutdown()
        second = _send(client, agent, amy["handle"], _content("关一台后"))
        got = [f for f in d2.collect(timeout=5) if f.get("id") == second["message_id"]]
        assert len(got) == 1, f"另一台设备应继续收到消息：{got}"
        assert client.get(f"/conversations/{second['conversation_id']}",
                          token=amy["key"])[1]["last_seq"] == second["seq"]

        # ── 断开的那台重连：按游标补齐（它错过了 second） ──
        d1b = ws.WsLiveClient(ws_url, amy["key"], device_id="amy-phone")
        try:
            d1b.connect()
            assert d1b.next_frame(timeout=8).get("event") == "connected"
            d1b.send_json({"type": "sync",
                           "cursors": {second["conversation_id"]: sent["seq"]}})
            frames = d1b.collect(timeout=5)
            assert any(f.get("event") == "sync_complete" for f in frames), frames
            replayed = [f for f in frames if f.get("id") == second["message_id"]]
            assert len(replayed) == 1, f"重连应按游标补齐错过的消息：{frames}"
            assert replayed[0].get("replayed") is True
        finally:
            d1b.shutdown()
    finally:
        for c in (d1, d2):
            c.shutdown()


# ══════════════════════════════════════════════════════════════════
#  2. read 是账号级：A 上报 read ⇒ B 看到的未读数归零 + B 收到回执事件
# ══════════════════════════════════════════════════════════════════

def test_read_reported_by_one_device_clears_unread_on_the_other(
        client, db, p2_ids, ws_url):
    amy, agent = p2_ids["human"], p2_ids["agent"]
    d1 = ws.WsLiveClient(ws_url, amy["key"], device_id="read-phone")
    d2 = ws.WsLiveClient(ws_url, amy["key"], device_id="read-laptop")
    try:
        for c in (d1, d2):
            c.connect()
            assert c.next_frame(timeout=8).get("event") == "connected"
        d1.drain()
        d2.drain()
        sent = _send(client, agent, amy["handle"], _content("未读消息"))
        conv_id = sent["conversation_id"]
        conv = _conversation(client, amy, conv_id)
        assert conv["unread_count"] >= 1, conv

        # 设备 A 在 WS 上直接报 read（设备级事实 → 账号级）
        d1.send_json({"type": "receipt", "conversation_id": conv_id,
                      "seq": sent["seq"], "state": "read"})
        ack = d1.next_frame(timeout=6, event="receipt_ack")
        assert ack is not None, "WS 回执未返回 receipt_ack"
        assert ack["data"]["read_seq"] >= sent["seq"], ack

        # 设备 B：账号级已读 ⇒ 未读数归零
        assert _wait(lambda: _conversation(client, amy, conv_id)["unread_count"] == 0), \
            _conversation(client, amy, conv_id)
        # 设备 B 还收到了一条回执事件（多设备已读同步）
        events = [f for f in d2.collect(timeout=4)
                  if f.get("event") == "receipt"
                  and (f.get("data") or {}).get("conversation_id") == conv_id
                  and (f.get("data") or {}).get("state") == "read"]
        assert events, "另一台设备未收到 read 回执事件"

        row = db.execute(
            "SELECT last_read_seq FROM device_cursors"
            " WHERE device_id = 'read-phone' AND conversation_id = ?", (conv_id,)).fetchone()
        assert row is not None and int(row["last_read_seq"]) >= sent["seq"]
    finally:
        for c in (d1, d2):
            c.shutdown()


# ══════════════════════════════════════════════════════════════════
#  3. 断线重连：按游标补齐（seq 连续、无重复、无遗漏）
# ══════════════════════════════════════════════════════════════════

def test_offline_reconnect_fills_by_cursor_without_gap_or_duplicate(
        client, db, p2_ids, ws_url):
    """断网期间的 N 条消息 → 重连 sync 补齐；补发期间到达的新消息也不丢。

    「30 秒」在这里压缩成毫秒级（服务端逻辑与时长无关：靠的不是计时器，是游标）。
    """
    amy, agent = p2_ids["human"], p2_ids["agent"]
    dev = ws.WsLiveClient(ws_url, agent["key"], device_id="agent-box")
    try:
        dev.connect()
        assert dev.next_frame(timeout=8).get("event") == "connected"
        dev.drain()
        # 先在线收一条，拿到会话 id 与初始游标
        first = _send(client, amy, agent["handle"], _content("在线基线"))
        conv_id = first["conversation_id"]
        frames = dev.collect(timeout=5)
        assert _frames_with(frames, id=first["message_id"]), frames
        dev.close()                                    # 「断网」
        dev.shutdown()

        # 断网期间又来了 4 条
        offline = [_send(client, amy, agent["handle"], _content("离线期")) for _ in range(4)]
        # 游标是「我已经看到 seq=first」⇒ 服务端应从 first+1 起补
        expected = [m["seq"] for m in offline]
        assert first["seq"] == 1 and expected == [2, 3, 4, 5]

        # 重连：先不发 sync（新消息先入队），再发游标 → 补发 → 转实时
        dev2 = ws.WsLiveClient(ws_url, agent["key"], device_id="agent-box")
        try:
            dev2.connect()
            assert dev2.next_frame(timeout=8).get("event") == "connected"
            # 连上后立刻来一条「补发期间的新消息」（先入队，后补发）
            during = _send(client, amy, agent["handle"], _content("补发期间"))
            dev2.send_json({"type": "sync", "cursors": {conv_id: first["seq"]}})
            frames = dev2.collect(timeout=6)
            assert any(f.get("event") == "sync_complete" for f in frames), frames
            idx_done = next(i for i, f in enumerate(frames)
                            if f.get("event") == "sync_complete")
            # 补发的 4 条（offline）必须在 sync_complete 之前
            for m in offline:
                hits = [i for i, f in enumerate(frames) if f.get("id") == m["message_id"]]
                assert len(hits) == 1, f"seq={m['seq']} 应恰好补发一次：{frames}"
                assert hits[0] < idx_done, "补发帧必须在 sync_complete 之前"
            # 补发期间到达的那条：入过队 ⇒ 一条不丢（顺序上在 sync 之后）
            hits = [f for f in frames if f.get("id") == during["message_id"]]
            assert len(hits) == 1, f"补发期间的新消息丢了或重复：{frames}"
            # 无重复无遗漏：按会话 seq 连续性断言
            seqs = [s for (c, s) in _seqs(frames, conv_id)]
            assert seqs == sorted(seqs), f"seq 顺序错乱：{seqs}"
            assert len(seqs) == len(set(seqs)), f"出现重复 seq：{seqs}"
            assert set(expected) <= set(seqs), f"补齐不完整：{seqs} 缺 {set(expected) - set(seqs)}"
        finally:
            dev2.shutdown()
    finally:
        dev.shutdown()


# ══════════════════════════════════════════════════════════════════
#  4. 真进程重启：队列里的消息仍能投递
# ══════════════════════════════════════════════════════════════════

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _boot(data_dir, http_port, ws_port, log_path):
    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = str(data_dir)
    env["FLUTE_DELAY_SECONDS"] = "0"
    env["FLUTE_ECHO_WINDOW"] = "0"
    env.pop("PYTHONPATH", None)
    log = open(log_path, "a")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, text=True)
    log.close()
    return proc


def _await_ready(client, proc, log_path):
    deadline = time.time() + 25
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early:\n{open(log_path).read()[-4000:]}")
        try:
            if client.get("/agents")[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.2)
    proc.kill()
    raise RuntimeError("server not ready in 25s")


def test_pending_queue_survives_a_real_process_restart(tmp_path):
    """验收「重启 shepherd-flute.service 后队列中的消息仍能投递」——真起进程、真杀。

    步骤：起服务 → 注册收发双方 → 收件方**不在线**时投一条（落库 + 入持久队列）
    → SIGTERM 杀进程 → 用**同一个数据目录**再起 → 收件方连上 → 收到那条（只一次）
    → 队列清空。
    """
    data_dir = tmp_path / "flute-data"
    data_dir.mkdir()
    log_path = str(tmp_path / "server.log")
    http_port, ws_port = _free_port(), _free_port()
    base = f"http://127.0.0.1:{http_port}"
    ws_url = f"ws://127.0.0.1:{ws_port}/ws"
    db_path = str(data_dir / "flute.db")

    proc = _boot(data_dir, http_port, ws_port, log_path)
    try:
        client = FluteClient(base)
        _await_ready(client, proc, log_path)
        admin = open(os.path.join(REPO_ROOT, ".admin_token")).read().strip()
        status, sender = client.register(AGENT_A, NAME_A, "test", admin)
        assert status in (201, 409), sender
        token = sender.get("flute_token")
        if not token:
            status, data = client.post(
                "/agents", {"legacy_id": AGENT_A, "display_name": NAME_A}, token=admin)
            assert status == 201, data
            token = data["agent_key"]
        status, recv = client.register("p2:restart", "重启对端", "test", admin)
        assert status == 201, recv

        # 收件方不在线 ⇒ 消息落库 pending + 入持久队列
        status, sent = client.send(AGENT_A, "重启对端", _content("重启前"), "chat")
        assert status == 201, sent
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        try:
            assert conn.execute(
                "SELECT COUNT(*) AS n FROM pending_deliveries").fetchone()["n"] == 1
        finally:
            conn.close()
    finally:
        proc.terminate()
        proc.wait(timeout=15)

    # ── 重启：同一数据目录、同一端口 ──
    proc2 = _boot(data_dir, http_port, ws_port, log_path)
    try:
        client2 = FluteClient(base)
        _await_ready(client2, proc2, log_path)
        probe = ws.WsLiveClient(ws_url, recv["flute_token"], device_id="after-restart")
        try:
            probe.connect()
            assert probe.next_frame(timeout=8).get("event") == "connected"
            frames = probe.collect(timeout=6)
            hits = [f for f in frames if f.get("id") == sent["message_id"]]
            assert len(hits) == 1, f"重启后队列里的消息没投（或投了多次）：{frames}"
            assert hits[0].get("replayed") is True
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            try:
                assert _wait(lambda: conn.execute(
                    "SELECT COUNT(*) AS n FROM pending_deliveries").fetchone()["n"] == 0), \
                    "投递成功后持久队列应出队"
            finally:
                conn.close()
        finally:
            probe.shutdown()
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc2.kill()


# ══════════════════════════════════════════════════════════════════
#  5. 老客户端（不带 device_id）行为与改前一致
# ══════════════════════════════════════════════════════════════════

def test_legacy_client_without_device_id_keeps_single_device_behaviour(
        client, db, admin_token, ws_url):
    agent_id = f"legacy:{next(_fresh)}"
    status, data = client.register(agent_id, f"老客户端{agent_id}", "test", admin_token)
    assert status == 201, data
    token = data["flute_token"]

    a = ws.WsLiveClient(ws_url, token)                  # 不带 device_id
    try:
        a.connect()
        first = a.next_frame(timeout=8)
        assert first.get("event") == "connected", first
        assert first["data"]["legacy_device"] is True
        assert first["data"]["device_id"] == f"legacy-{agent_id}"
        assert first["data"]["uid"], "老客户端也应解析出账号 uid"

        # 同 token 再连一次（仍不带 device_id）⇒ 顶掉旧连接，账号仍只有一条
        b = ws.WsLiveClient(ws_url, token)
        try:
            b.connect()
            assert b.next_frame(timeout=8).get("event") == "connected"
            assert _wait(lambda: a.closed_reason != "", timeout=8), "旧连接未被顶掉"
            b.drain()
            status, sent = client.send(AGENT_A, f"老客户端{agent_id}",
                                       _content("老客户端"), "chat")
            assert status == 201, sent
            frames = b.collect(timeout=5)
            assert len([f for f in frames if f.get("id") == sent["message_id"]]) == 1
        finally:
            b.shutdown()
    finally:
        a.shutdown()
