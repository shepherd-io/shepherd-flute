"""推送延迟按方向分档 + 回声窗口解耦（v5.2）
================================================================================

现场（就是设计卡 TASK-0002 的证词）：牧笛「人 → 智能体」落库 → 适配器
固定 12 秒（msg 4627/4629/4631 实测 12.27 / 12.38 / 13.03s），同一台机器上
飞书同链路只要 1.7s。根因是一个常量同时干了两件事 —— 推送延迟和回声去重窗口，
而那 12 秒本来只为 A2A 防回环（两个智能体高速乒乓会烧 token、互相刷屏、
上下文互相污染）。

本文件钉住 v5.2 的四条口径（全部走真实 REST + 真实 WS，不 import 服务端内部）：

1. **人 → 智能体 ≤ 1s**，而 **A2A 仍保持默认 12s**（同一实例内对照，不靠猜）
2. **一条 A2A 档消息不堵住紧随其后的人消息** —— 旧实现是「取一条 → sleep 到底」，
   单线程串行阻塞；新实现是最小堆 + 条件变量（按 send_at 出队）
3. **同一收件方连发两条（间隔 0.5s）**：都在 1s 内到达，顺序不乱
4. **回声窗口与延迟解耦**：两档延迟都归零时，重复内容仍在 `FLUTE_ECHO_WINDOW`
   内被挡（返回 `echo_skipped`）；窗口归零才放行 —— 「把延迟调小」不再等于
   顺手摘掉防回环层
5. **20 轮 A2A 对话**：无重复投递、无自我回环（投递层 msg_id 幂等兜底）
"""

import contextlib
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from conftest import FluteClient
import flute_ws as ws

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER_PY = os.path.join(REPO_ROOT, "server.py")
ADMIN_TOKEN_FILE = os.path.join(REPO_ROOT, ".admin_token")

AGENT_A = "test:a"
AGENT_B = "test:b"
NAME_A = "测试A"
NAME_B = "测试B"

HUMAN_UID = "K8PMERMPYZXYYW9S"
HUMAN_HANDLE = "mumuian"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _msg_id() -> str:
    return "DLY" + uuid.uuid4().hex.upper()[:22]


class Server:
    """一个隔离的牧笛实例（临时数据目录 + 随机端口）。"""

    def __init__(self, proc, client, ws_url, data_dir, log_path):
        self.proc = proc
        self.client = client
        self.ws_url = ws_url
        self.data_dir = data_dir
        self.log_path = log_path
        self.admin = ""

    # ── 身份 ────────────────────────────────────────────
    def register(self, agent_id: str, name: str) -> str:
        """注册智能体，返回可直接握手的 token。"""
        status, body = self.client.register(agent_id, name, "test", self.admin)
        assert status in (201, 409), body
        token = (body or {}).get("flute_token")
        if not token:
            status, data = self.client.post(
                "/agents", {"legacy_id": agent_id, "display_name": name},
                token=self.admin)
            assert status == 201, data
            token = data["flute_token"]
        return token

    def register_human(self) -> str:
        """注册一个人账号并签一枚 device_key（人 → 智能体 的凭据）。"""
        status, body = self.client.post(
            "/accounts",
            {"kind": "human", "uid": HUMAN_UID, "handle": HUMAN_HANDLE,
             "display_name": "牧羊人"},
            token=self.admin,
        )
        assert status == 201, body
        status, key = self.client.post(
            f"/accounts/{HUMAN_UID}/device-keys", {"label": "web"}, token=self.admin)
        assert status == 201, key
        return key["device_key"]

    def log_tail(self, n: int = 4000) -> str:
        try:
            with open(self.log_path, "r", encoding="utf-8", errors="replace") as fh:
                return fh.read()[-n:]
        except OSError:
            return ""


@contextlib.contextmanager
def start_server(**env_extra):
    """起一个隔离实例；`env_extra` 原样进环境变量（档位/窗口都在这里配）。"""
    data_dir = tempfile.mkdtemp(prefix="flute-tiers-")
    http_port, ws_port = _free_port(), _free_port()
    log_path = os.path.join(data_dir, "server.log")

    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = data_dir
    env["FLUTE_LOG_DEBUG"] = "0"
    env.pop("PYTHONPATH", None)
    for name, value in env_extra.items():
        env[name] = str(value)

    log = open(log_path, "w")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, text=True)
    log.close()

    client = FluteClient(f"http://127.0.0.1:{http_port}")
    server = Server(proc, client, f"ws://127.0.0.1:{ws_port}/ws", data_dir, log_path)
    try:
        deadline = time.time() + 25
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"server exited early:\n{server.log_tail()}")
            try:
                if client.get("/agents")[0] == 200:
                    break
            except Exception:
                pass
            time.sleep(0.1)
        else:
            raise RuntimeError("server not ready in 25s")
        with open(ADMIN_TOKEN_FILE) as fh:
            server.admin = fh.read().strip()
        yield server
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        with contextlib.suppress(OSError):
            shutil.rmtree(data_dir, ignore_errors=True)


def _next_message(probe: ws.WsLiveClient, timeout: float) -> tuple[dict | None, float]:
    """取下一帧**消息**（带 `id` 的裸消息帧），返回 (帧, 收到时刻)。"""
    deadline = time.time() + timeout
    while True:
        remain = deadline - time.time()
        if remain <= 0:
            return None, time.time()
        frame = probe.next_frame(timeout=remain)
        if frame is None:
            return None, time.time()
        if isinstance(frame, dict) and frame.get("id") is not None:
            return frame, time.time()


def _connect(server: Server, token: str, device_id: str | None = None) -> ws.WsLiveClient:
    probe = ws.WsLiveClient(server.ws_url, token, device_id=device_id)
    probe.connect()
    probe.next_frame(timeout=6)      # connected 帧（带 hello）
    probe.drain()
    return probe


# ══════════════════════════════════════════════════════════════════
#  ① 默认配置：人 → 智能体 ≤1s，A2A 仍是 12s（同一实例内对照）
# ══════════════════════════════════════════════════════════════════

def test_default_h2a_is_fast_while_a2a_keeps_12s():
    """不设任何延迟变量（生产默认）：人档 0、A2A 档 12。"""
    with start_server(FLUTE_ECHO_WINDOW="0") as srv:
        token_b = srv.register(AGENT_B, NAME_B)
        srv.register(AGENT_A, NAME_A)
        human_key = srv.register_human()
        probe_b = _connect(srv, token_b)
        try:
            # ── 人 → 智能体 ──
            t0 = time.time()
            status, body = srv.client.post(
                "/messages",
                {"to": AGENT_B, "msg_id": _msg_id(), "msg_type": "chat",
                 "content": f"人在吗 {uuid.uuid4().hex[:6]}"},
                token=human_key)
            assert status == 201, body
            frame, t_recv = _next_message(probe_b, timeout=20)
            assert frame is not None, "人发的那条没到智能体"
            h2a = t_recv - t0
            assert h2a <= 1.0, f"人 → 智能体应 ≤1s，实测 {h2a:.2f}s"

            # ── 智能体 → 智能体（默认 12s 档）──
            t1 = time.time()
            status, body = srv.client.post(
                "/messages/to",
                {"from": AGENT_A, "to": NAME_B, "type": "chat",
                 "content": f"A2A 默认档探测 {uuid.uuid4().hex[:6]}"})
            assert status in (200, 201), body
            frame2, t_recv2 = _next_message(probe_b, timeout=25)
            assert frame2 is not None, "A2A 那条没到"
            a2a = t_recv2 - t1
            assert 8.0 <= a2a <= 18.0, f"A2A 默认档应是 12s 量级，实测 {a2a:.2f}s"
        finally:
            probe_b.shutdown()


# ══════════════════════════════════════════════════════════════════
#  ② 最小堆：A2A 档的等待不堵住人消息
# ══════════════════════════════════════════════════════════════════

def test_a2a_delay_does_not_block_a_human_message():
    """先排一条 2s 档的 A2A，0.2s 后再发一条人消息 —— 人消息必须 ≤1s 到。

    旧实现（取一条 → time.sleep 到底）会让人消息排在那 2 秒后面，
    实测就是卡片的 12/13 秒漂移；堆化之后两者互不阻塞。
    """
    with start_server(FLUTE_A2A_DELAY_SECONDS="2", FLUTE_H2A_DELAY_SECONDS="0",
                      FLUTE_ECHO_WINDOW="0") as srv:
        token_b = srv.register(AGENT_B, NAME_B)
        srv.register(AGENT_A, NAME_A)
        human_key = srv.register_human()
        probe_b = _connect(srv, token_b)
        try:
            status, body = srv.client.post(
                "/messages/to",
                {"from": AGENT_A, "to": NAME_B, "type": "chat",
                 "content": f"慢档 A2A {uuid.uuid4().hex[:6]}"})
            assert status in (200, 201), body

            time.sleep(0.2)
            t0 = time.time()
            status, human_body = srv.client.post(
                "/messages",
                {"to": AGENT_B, "msg_id": _msg_id(), "msg_type": "chat",
                 "content": f"人赶时间 {uuid.uuid4().hex[:6]}"},
                token=human_key)
            assert status == 201, human_body

            first, t_first = _next_message(probe_b, timeout=1.5)
            assert first is not None, "人消息被 A2A 的等待堵住了"
            assert first.get("id") == human_body["message_id"], \
                f"先到的不该是慢档 A2A：{first}"
            assert t_first - t0 <= 1.0, f"人消息 {t_first - t0:.2f}s 才到"

            second, _t_second = _next_message(probe_b, timeout=5)
            assert second is not None and second.get("id") == body["message_id"], \
                "A2A 那条没有按自己的档位到达"
        finally:
            probe_b.shutdown()


# ══════════════════════════════════════════════════════════════════
#  ③ 同一收件方连发两条（间隔 0.5s）：都 ≤1s，顺序不乱
# ══════════════════════════════════════════════════════════════════

def test_two_human_messages_05s_apart_both_arrive_within_1s_in_order():
    with start_server(FLUTE_A2A_DELAY_SECONDS="0", FLUTE_H2A_DELAY_SECONDS="0",
                      FLUTE_ECHO_WINDOW="0") as srv:
        token_b = srv.register(AGENT_B, NAME_B)
        human_key = srv.register_human()
        probe_b = _connect(srv, token_b)
        try:
            sent = []
            for i in (1, 2):
                t0 = time.time()
                status, body = srv.client.post(
                    "/messages",
                    {"to": AGENT_B, "msg_id": _msg_id(), "msg_type": "chat",
                     "content": f"连发第{i}条 {uuid.uuid4().hex[:6]}"},
                    token=human_key)
                assert status == 201, body
                sent.append((body["message_id"], t0))
                if i == 1:
                    time.sleep(0.5)

            got = []
            for _ in (1, 2):
                frame, t_recv = _next_message(probe_b, timeout=5)
                assert frame is not None, "少收了一条"
                got.append((frame["id"], t_recv))

            assert [g[0] for g in got] == [s[0] for s in sent], \
                f"顺序乱了：发送 {[s[0] for s in sent]} 收到 {[g[0] for g in got]}"
            for (mid, t_send), (_, t_recv) in zip(sent, got):
                assert t_recv - t_send <= 1.0, \
                    f"{mid} 用了 {t_recv - t_send:.2f}s（应 ≤1s）"
        finally:
            probe_b.shutdown()


# ══════════════════════════════════════════════════════════════════
#  ④ 回声窗口与延迟解耦
# ══════════════════════════════════════════════════════════════════

def test_echo_window_survives_zero_delays():
    """两档延迟都 0 时，默认 12s 回声窗口**仍然生效**（旧实现里它跟着延迟一起没了）。"""
    with start_server(FLUTE_A2A_DELAY_SECONDS="0", FLUTE_H2A_DELAY_SECONDS="0") as srv:
        srv.register(AGENT_A, NAME_A)
        srv.register(AGENT_B, NAME_B)
        content = f"同一句话 {uuid.uuid4().hex[:6]}"
        status, first = srv.client.send(AGENT_A, NAME_B, content, "chat")
        assert status in (200, 201), first
        status, second = srv.client.send(AGENT_A, NAME_B, content, "chat")
        assert status == 200 and second.get("status") == "echo_skipped", \
            f"重复内容应被回声窗口挡住：{status} {second}"


def test_echo_window_zero_allows_repeats():
    """`FLUTE_ECHO_WINDOW=0` 才放行重复内容（显式关掉内容层去重）。"""
    with start_server(FLUTE_A2A_DELAY_SECONDS="0", FLUTE_H2A_DELAY_SECONDS="0",
                      FLUTE_ECHO_WINDOW="0") as srv:
        srv.register(AGENT_A, NAME_A)
        srv.register(AGENT_B, NAME_B)
        content = f"同一句话 {uuid.uuid4().hex[:6]}"
        status, first = srv.client.send(AGENT_A, NAME_B, content, "chat")
        assert status in (200, 201), first
        status, second = srv.client.send(AGENT_A, NAME_B, content, "chat")
        assert status in (200, 201) and second.get("status") != "echo_skipped", \
            f"窗口归零后不应再判回声：{status} {second}"
        assert second["message_id"] != first["message_id"]


# ══════════════════════════════════════════════════════════════════
#  ⑤ 20 轮 A2A：不重复投递、不自我回环
# ══════════════════════════════════════════════════════════════════

def test_twenty_rounds_a2a_no_duplicate_delivery_no_self_echo():
    """20 轮乒乓：每方只收到**对方**的 20 帧，无一重复、无自我回声。"""
    rounds = 20
    with start_server(FLUTE_A2A_DELAY_SECONDS="0", FLUTE_H2A_DELAY_SECONDS="0",
                      FLUTE_ECHO_WINDOW="0") as srv:
        token_a = srv.register(AGENT_A, NAME_A)
        token_b = srv.register(AGENT_B, NAME_B)
        probe_a = _connect(srv, token_a)
        probe_b = _connect(srv, token_b)
        try:
            for i in range(rounds):
                status, body = srv.client.post(
                    "/messages/to",
                    {"from": AGENT_A, "to": NAME_B, "type": "chat",
                     "msg_id": _msg_id(), "content": f"A→B 第{i + 1}轮"})
                assert status in (200, 201), body
                status, body = srv.client.post(
                    "/messages/to",
                    {"from": AGENT_B, "to": NAME_A, "type": "chat",
                     "msg_id": _msg_id(), "content": f"B→A 第{i + 1}轮"})
                assert status in (200, 201), body

            frames_b = _collect_messages(probe_b, rounds, timeout=8)
            frames_a = _collect_messages(probe_a, rounds, timeout=8)
            assert len(frames_b) == rounds, f"B 收到 {len(frames_b)} 帧（应 {rounds}）"
            assert len(frames_a) == rounds, f"A 收到 {len(frames_a)} 帧（应 {rounds}）"

            ids_b = [f["id"] for f in frames_b]
            ids_a = [f["id"] for f in frames_a]
            assert len(set(ids_b)) == rounds, f"B 有重复投递：{ids_b}"
            assert len(set(ids_a)) == rounds, f"A 有重复投递：{ids_a}"
            assert not set(ids_a) & set(ids_b), "同一条被投给了双方（自我回声）"
            assert all("A→B" in str(f.get("content")) for f in frames_b), \
                "B 收到了不该收到的内容"
            assert all("B→A" in str(f.get("content")) for f in frames_a), \
                "A 收到了不该收到的内容"
        finally:
            probe_a.shutdown()
            probe_b.shutdown()


def _collect_messages(probe: ws.WsLiveClient, want: int, timeout: float) -> list[dict]:
    out: list[dict] = []
    deadline = time.time() + timeout
    while len(out) < want:
        remain = deadline - time.time()
        if remain <= 0:
            break
        frame, _ = _next_message(probe, timeout=remain)
        if frame is None:
            break
        out.append(frame)
    return out
