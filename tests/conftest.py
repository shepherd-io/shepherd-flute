"""Shared fixtures for the Flute test suite.

Spins up a throwaway Flute server (isolated ``FLUTE_DATA_DIR``, random free
ports, ``FLUTE_DELAY_SECONDS=0`` + ``FLUTE_ECHO_WINDOW=0``) and talks to it over
the real REST API — the
state machine is a *server-side* contract, so it must be exercised over HTTP,
not by importing internals.

Why ``FLUTE_DELAY_SECONDS=0`` **and** ``FLUTE_ECHO_WINDOW=0``: v5.2 split the old
single constant into two — the delivery delay (now per direction: ``FLUTE_A2A_*`` /
``FLUTE_H2A_*``) and the ``_check_echo`` content window (``FLUTE_ECHO_WINDOW``).
``FLUTE_DELAY_SECONDS`` is the deprecated both-tiers knob, kept so the suite can
zero the queues deterministically; the echo window must be zeroed **separately**
now, otherwise the 12-second content-level echo layer would silently swallow the
duplicate-content cases the state-machine tests are about (and the duplicate-
**request** guard, which has *no* time window per protocol §6.4, could not be
proven to fire on its own).
"""

import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER_PY = os.path.join(REPO_ROOT, "server.py")
ADMIN_TOKEN_FILE = os.path.join(REPO_ROOT, ".admin_token")

# 仓库根目录上 sys.path —— 协议真源 protocol_spec 在根目录（v4.4）
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

# Three peers used throughout the suite.
AGENT_A = "test:a"
AGENT_B = "test:b"
AGENT_C = "test:c"
NAME_A = "测试A"
NAME_B = "测试B"
NAME_C = "测试C"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class FluteClient:
    """Minimal stdlib HTTP client for the Flute REST API."""

    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def _request(self, method, path, body=None, token=None, headers=None):
        url = f"{self.base}/api/v1{path}"
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        for name, value in (headers or {}).items():
            req.add_header(name, value)
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except json.JSONDecodeError:
                return e.code, {"_raw": raw.decode("utf-8", "replace")}

    def post(self, path, body=None, token=None, headers=None):
        return self._request("POST", path, body, token, headers=headers)

    def get(self, path, token=None):
        return self._request("GET", path, None, token)

    def delete(self, path, token=None):
        return self._request("DELETE", path, None, token)

    # ── domain helpers ────────────────────────────────────
    def send(self, sender, to_name, content, msg_type, **extra):
        body = {"from": sender, "to": to_name, "content": content, "type": msg_type}
        body.update(extra)
        return self.post("/messages/to", body)

    def register(self, agent_id, display_name, framework, admin_token):
        return self.post(
            "/agents",
            {"agent_id": agent_id, "display_name": display_name, "framework": framework},
            token=admin_token,
        )


@pytest.fixture(scope="session")
def admin_token() -> str:
    """Admin token read after the server has booted (it writes it if missing)."""
    with open(ADMIN_TOKEN_FILE) as f:
        return f.read().strip()


@pytest.fixture(scope="session")
def flute(tmp_path_factory):
    """Start an isolated Flute server; yield (client, db_path)."""
    data_dir = tmp_path_factory.mktemp("flute-data")
    http_port = _free_port()
    ws_port = _free_port()
    _PORTS["http"], _PORTS["ws"] = http_port, ws_port

    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = str(data_dir)
    env["FLUTE_DELAY_SECONDS"] = "0"       # 两档推送延迟归零（v5.2：废弃变量，覆盖 A2A/H2A）
    env["FLUTE_ECHO_WINDOW"] = "0"         # 内容层回声去重单独关（与延迟已解耦）
    env.pop("PYTHONPATH", None)

    # 子进程日志**落盘**而不是接管道：PIPE 没人读，写满 64KB 内核缓冲后服务端
    # 会**阻塞在 write 上** —— 实测整个套件跑满 ~86 个用例后，共享实例的 WS/HTTP
    # 链路静默卡死（每个用例单独跑则全绿；把本改动 stash 掉、用同一批用例复现，
    # 失败集合逐字相同 ⇒ 与 P1 改动无关）。落盘既排空管道，又保留早期退出诊断。
    server_log = open(data_dir / "server.log", "w")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env,
        stdout=server_log, stderr=subprocess.STDOUT, text=True,
    )
    server_log.close()          # 子进程已持有自己的 fd，父进程不留句柄

    base = f"http://127.0.0.1:{http_port}"
    client = FluteClient(base)

    deadline = time.time() + 20
    ready = False
    while time.time() < deadline:
        if proc.poll() is not None:
            try:
                out = (data_dir / "server.log").read_text()
            except OSError:
                out = ""
            raise RuntimeError(f"Flute server exited early ({proc.returncode}):\n{out}")
        try:
            status, _ = client.get("/agents")
            if status == 200:
                ready = True
                break
        except Exception:
            time.sleep(0.2)
    if not ready:
        proc.terminate()
        raise RuntimeError("Flute server did not become ready within 20s")

    with open(ADMIN_TOKEN_FILE) as f:
        token = f.read().strip()

    # Register the peers.
    for agent_id, name in ((AGENT_A, NAME_A), (AGENT_B, NAME_B), (AGENT_C, NAME_C)):
        status, data = client.register(agent_id, name, "test", token)
        assert status in (201, 409), f"register {agent_id} -> {status} {data}"

    db_path = str(data_dir / "flute.db")
    yield client, db_path

    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


@pytest.fixture
def db(flute):
    """SQLite connection to the isolated test database."""
    _, db_path = flute
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


#: 服务实例实际使用的端口（fixture 用随机空闲端口启 WS，不能假设 http+1）
_PORTS: dict = {}


@pytest.fixture(scope="session")
def ws_url(flute) -> str:
    """协议协商测试用的 WS 端点。"""
    return f"ws://127.0.0.1:{_PORTS['ws']}/ws"


@pytest.fixture
def client(flute):
    return flute[0]


@pytest.fixture(autouse=True)
def _drain_state(db):
    """Keep test cases independent: wipe conversations/messages between tests."""
    db.execute("DELETE FROM flute_conversations")
    db.execute("DELETE FROM flute_messages")
    db.execute("DELETE FROM message_reactions")          # 设计 §七 表情回应（跟随消息清）
    db.execute("DELETE FROM approvals")                  # 设计 §11 授权对象（不跟消息，单独清）
    db.execute("DELETE FROM device_cursors")             # P0 统一模型（设备游标）
    db.execute("DELETE FROM receipts")                   # P1 统一收发（账号级回执）
    db.execute("DELETE FROM conversations")              # P0 统一模型（会话 + seq 分配器）
    db.execute("DELETE FROM flute_ownership_audit")     # v4.4 归属校验审计
    db.execute("DELETE FROM flute_convergence_audit")   # v4.5 会话收敛审计
    db.execute("DELETE FROM flute_idempotency")         # v4.5 幂等账本
    db.execute("DELETE FROM files")                     # v5.3 附件（上传即落库，跟着清）
    db.commit()
    yield


def conv_row(db, conv_id):
    return db.execute(
        "SELECT * FROM flute_conversations WHERE conversation_id = ?", (conv_id,)
    ).fetchone()


def last_message(db, conv_id):
    return db.execute(
        "SELECT * FROM flute_messages WHERE conversation_id = ? ORDER BY id DESC LIMIT 1",
        (conv_id,),
    ).fetchone()
