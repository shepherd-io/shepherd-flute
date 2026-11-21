"""连接层告警去重 · connection-layer alert dedup（F2 收口）
================================================================================

设计依据：`docs/design/message-reliability.md` 附录「投递链路可靠性修复要求」。

事故形态（2026-09-24 实测）：某 agent 入站通道静默失效 ~1.5h，牧笛侧**持续尝试推送**，
每条待投消息都打一行 `[flute][ERROR] connection-layer no_connection: …`
（外加一条 NO QUEUE debug 行）⇒ journal 被同一个 agent 刷成
复读机约 1.5 小时；而「首次必须看得见」又要求不能静默。

收口口径 —— **只收敛日志，不收敛账**：

  * 同一 agent 在**同一次失联期**内只打**第一行**（ERROR 行 ＋ NO QUEUE 行）
  * DB `flute_connection_alerts` 仍**逐条**记账 ⇒ 对账能力不丢
  * 失联期 = 「首次发现无活动连接」→「重新武装」；
    重新武装 = **重连成功** 或 **投递成功**
  * `FLUTE_WS_ALERT_DEDUP=0` ⇒ 摘除本层（每次投递都打一行 = 接线后的行为）← 反证依据

跑法：``python3 -m pytest tests/test_connection_alert_dedup.py -q``
"""

import itertools
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

from conftest import AGENT_A, REPO_ROOT, SERVER_PY, FluteClient, _free_port

import flute_ws as ws

pytest.importorskip("websockets")

_seq = itertools.count(1)
_fresh = itertools.count(1)


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _log_path(flute) -> Path:
    """服务端日志（夹具已把它落盘到数据目录 —— 既排空管道、又保留诊断）。"""
    return Path(flute[1]).parent / "server.log"


def _lines(log_path: Path, agent_id: str) -> dict:
    """该 agent 在日志里**看得见**的两行（ERROR 告警行 ＋ NO QUEUE debug 行）。"""
    out = {"error": [], "no_queue": []}
    try:
        text = log_path.read_text(errors="replace")
    except OSError:
        return out
    for line in text.splitlines():
        if "connection-layer no_connection" in line and f"agent={agent_id}" in line:
            out["error"].append(line)
        elif "NO QUEUE for" in line and line.rstrip().endswith(agent_id):
            out["no_queue"].append(line)
    return out


def _alerts(client, agent_id: str, event: str = "") -> list:
    """读连接层告警（/api/v1/connections 的 alerts 段）。"""
    status, data = client.get("/connections?limit=200")
    assert status == 200, data
    return [r for r in data.get("alerts", [])
            if r.get("agent_id") == agent_id
            and (not event or r.get("event") == event)]


def _status(db, msg_id):
    row = db.execute(
        "SELECT delivery_status FROM flute_messages WHERE id = ?", (msg_id,)
    ).fetchone()
    return row["delivery_status"] if row else None


def _connected(client, agent_id: str) -> bool:
    status, data = client.get("/connections?limit=50")
    assert status == 200, data
    for row in data.get("agents", []):
        if row.get("agent_id") == agent_id:
            return bool(row.get("connected"))
    return False


def _wait(cond, timeout: float = 8.0, interval: float = 0.1) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


@pytest.fixture
def peer(client, admin_token):
    """造一个投递对象（agent_id, display_name, token）；agent_id 每个用例都新。"""
    n = next(_fresh)
    agent_id = f"dedup:{n}"
    display = f"去重对端{n}"
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status == 201, data
    return agent_id, display, data["flute_token"]


# ══════════════════════════════════════════════════════════════════════
#  1 · 同一次失联期内只打第一行（日志收敛，DB 不收敛）
# ══════════════════════════════════════════════════════════════════════

def test_no_connection_log_is_deduped_per_outage(client, db, peer, flute):
    """一次失联里投 3 条 ⇒ 日志 **1 行**；DB **3 条**；3 条都保留待投。

    「首次必须看得见」与「不得刷屏」两条同时成立才是收口成功：
    只满足前者 = 事故原样（journal 刷屏），只满足后者 = 静默丢弃（更糟）。
    """
    agent_id, display, _token = peer
    log_path = _log_path(flute)

    ids = []
    for _ in range(3):
        status, data = client.send(AGENT_A, display, _content("失联"), "chat")
        assert status == 201, data
        ids.append(data["message_id"])

    # 账（DB）：逐条，一条不少
    assert _wait(lambda: len(_alerts(client, agent_id, "no_connection")) == 3), \
        f"DB 应逐条记账 3 条：{_alerts(client, agent_id, 'no_connection')}"
    assert all(a["level"] == "ERROR"
               for a in _alerts(client, agent_id, "no_connection")), "告警应为 ERROR 级"

    # 日志：第一行看得见（验收 3「NO QUEUE ⇒ 有告警输出」），后续被收敛
    assert _wait(lambda: len(_lines(log_path, agent_id)["error"]) >= 1), \
        "首条 no_connection 没有 ERROR 输出（静默丢弃）"
    time.sleep(1.0)  # 稳态：再等一拍，不给「迟到的行」留窗口
    counts = _lines(log_path, agent_id)
    assert len(counts["error"]) == 1, f"失联期内 ERROR 行应为 1：{counts['error']}"
    assert len(counts["no_queue"]) == 1, f"失联期内 NO QUEUE 行应为 1：{counts['no_queue']}"

    # 不丢：三条都还是 pending（收敛日志 ≠ 收敛投递）
    assert all(_status(db, i) == "pending" for i in ids), \
        [_status(db, i) for i in ids]


# ══════════════════════════════════════════════════════════════════════
#  2 · 重新武装：重连成功 / 投递成功之后，下一次失联重新打第一行
# ══════════════════════════════════════════════════════════════════════

def test_log_rearms_after_reconnect_and_delivery(client, db, peer, ws_url, flute):
    """失联期 1 打 1 行 ⇒ 重连并投递成功 ⇒ 失联期 2 **再打 1 行**（不是永久哑掉）。

    去重的正确性有两面：不失联时不刷屏（用例 1），**真的又失联了必须还能看见**
    （本用例）。少了这一面，就成了「第一次之后永远静默」——比刷屏更难查。
    """
    agent_id, display, token = peer
    log_path = _log_path(flute)

    # ── 失联期 1：两条 ⇒ 1 行 ──
    for _ in range(2):
        status, data = client.send(AGENT_A, display, _content("失联一"), "chat")
        assert status == 201, data
    assert _wait(lambda: len(_alerts(client, agent_id, "no_connection")) == 2)
    assert _wait(lambda: len(_lines(log_path, agent_id)["error"]) == 1)
    assert len(_lines(log_path, agent_id)["error"]) == 1

    # ── 重连 ＋ 投递成功 ⇒ 重新武装 ──
    c = ws.WsLiveClient(ws_url, token)
    try:
        c.connect()
        assert c.next_frame(timeout=8) is not None, "首帧（connected）未到达"
        assert _wait(lambda: _connected(client, agent_id)), "服务端未登记连接"
        status, data = client.send(AGENT_A, display, _content("重连后"), "chat")
        assert status == 201, data
        delivered_id = data["message_id"]
        assert c.next_frame(timeout=8) is not None, "重连后未立即收到消息"
        assert _wait(lambda: _status(db, delivered_id) == "delivered"), \
            f"投递未走正常路径（{_status(db, delivered_id)}）"

        # ── 失联期 2：断开后再投一条 ⇒ 第 2 行 ──
        c.close()
        assert _wait(lambda: not _connected(client, agent_id)), "连接未摘除"
    finally:
        c.shutdown()

    status, data = client.send(AGENT_A, display, _content("失联二"), "chat")
    assert status == 201, data
    second_id = data["message_id"]

    assert _wait(lambda: len(_lines(log_path, agent_id)["error"]) == 2), \
        f"新的失联期没有重新打第一行：{_lines(log_path, agent_id)['error']}"
    time.sleep(0.8)
    assert len(_lines(log_path, agent_id)["error"]) == 2, "失联期 2 内部仍应只有 1 行"
    # 账照旧逐条（失联期 1 两条 ＋ 失联期 2 一条 = 3）
    assert _wait(lambda: len(_alerts(client, agent_id, "no_connection")) == 3), \
        f"DB 条数不对：{len(_alerts(client, agent_id, 'no_connection'))}"
    assert _status(db, second_id) == "pending"


# ══════════════════════════════════════════════════════════════════════
#  3 · 开关可见（加法可摘除）＋ 反证：摘除后每条都打一行
# ══════════════════════════════════════════════════════════════════════

def test_alert_dedup_knob_is_declared(client):
    """F2 收口：`alert_dedup` 在 `/connections` 的 knobs 里可见（可观测、可摘除）。"""
    status, data = client.get("/connections")
    assert status == 200, data
    assert data["knobs"]["alert_dedup"] is True, data["knobs"]


def test_dedup_removed_prints_every_line(flute, admin_token):
    """反证：`FLUTE_WS_ALERT_DEDUP=0`（摘除本层）⇒ 同一个场景打出 **3 行**。

    与用例 1 是同一场景（3 条待投、同一 agent），只有开关不同：1 行 vs 3 行
    ⇒ 证明「1 行」确实由这层去重收敛而来，而不是日志本来就只有一行。

    隔离实例：随机端口 ＋ 临时数据目录（**不动生产服务**；日志同样落盘，不接管道）。
    """
    proc, boot = _boot_isolated(admin_token, {"FLUTE_WS_ALERT_DEDUP": "0"})
    client, data_dir = boot
    try:
        n = next(_fresh)
        agent_id, display = f"dedup-off:{n}", f"去重关闭对端{n}"
        status, data = client.register(agent_id, display, "test", admin_token)
        assert status == 201, data
        for sender, name in ((AGENT_A, "摘除发送方"),):
            status, _ = client.register(sender, name, "test", admin_token)
            assert status in (201, 409)

        for _ in range(3):
            status, data = client.send(AGENT_A, display, _content("摘除"), "chat")
            assert status == 201, data

        log_path = Path(data_dir) / "server.log"
        assert _wait(lambda: len(_lines(log_path, agent_id)["error"]) == 3, timeout=10), \
            f"摘除开关后应每条都打：{_lines(log_path, agent_id)['error']}"
        counts = _lines(log_path, agent_id)
        assert len(counts["error"]) == 3, counts["error"]
        assert len(counts["no_queue"]) == 3, counts["no_queue"]
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _boot_isolated(admin_token: str, extra_env: dict):
    """起一个**隔离实例**（随机端口 ＋ 临时数据目录），返回 ``(proc, (client, data_dir))``。"""
    data_dir = tempfile.mkdtemp(prefix="flute-dedup-")
    http_port, ws_port = _free_port(), _free_port()
    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = data_dir
    env["FLUTE_DELAY_SECONDS"] = "0"
    env["FLUTE_ECHO_WINDOW"] = "0"
    env.pop("PYTHONPATH", None)
    env.update(extra_env)

    server_log = open(os.path.join(data_dir, "server.log"), "w")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env,
        stdout=server_log, stderr=subprocess.STDOUT, text=True,
    )
    server_log.close()

    client = FluteClient(f"http://127.0.0.1:{http_port}")
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"隔离实例提前退出（{proc.returncode}）")
        try:
            if client.get("/agents")[0] == 200:
                return proc, (client, data_dir)
        except Exception:
            time.sleep(0.2)
    proc.terminate()
    raise RuntimeError("隔离实例 20s 未就绪")
