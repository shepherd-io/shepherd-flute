"""牧笛 CLI 兜底腿的幂等键 `--msg-id`（协议 v4.6「投递归属」· §6.5）

真源：`spec/protocol.yaml · delivery_ownership.idempotency_key`（当前 = `msg_id`）；
契约说明：`docs/protocol.md` §6.5「幂等键（必带）」。

背景：Hermes 客户端主腿（适配器 HTTP）已带稳定 `msg_id`；但**适配器不认识的类型
会走 CLI 兜底腿**（`_send_via_fallback_cli`）。本卡给这条腿补上同一个键的入口 ——
否则这条腿上的重投会真的造出第二条消息（新范式下的死角）。

本文件只验四件事：

  ① **向后兼容**：不给 `--msg-id` ⇒ 出站 body 与改动前**逐字一致**（老调用方零变化）。
  ② **加法**：给了 ⇒ 键**原样**出现在 body，字段名取自真源（不是本地副本）。
  ③ **端到端**：同一 `--msg-id` 经 CLI 重投两次 ⇒ 服务端只落一条（幂等命中）。
  ④ **自解释**：`flute send --help` 说清这个键是干什么的。

body 断言用一条**本地捕获端点**（stdlib `http.server`）拿到 CLI 真正发出的
请求字节 —— 不靠导入 CLI 内部函数，也不靠服务端二次推断。
"""

import importlib.machinery
import importlib.util
import json
import os
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from conftest import AGENT_A, NAME_B, REPO_ROOT
from protocol_spec import get_spec

SPEC = get_spec()

CLI = os.path.join(REPO_ROOT, "cli", "flute")

#: 真源声明的出站幂等键字段名（本文件里唯一一处硬编码，用于守卫真源对齐）
CONTRACT_KEY = SPEC.idempotency_key_name()

#: 不带任何加法字段时，`flute send` 应发出的 body —— 老调用方的协议面
LEGACY_BODY = {
    "from": "hermes:cli-leg",
    "to": "测试B",
    "content": "旧行为",
    "type": "task",
}


# ═══════════════════════════════════════════════════════════════
#  捕获端点 —— 拿到 CLI 真正发出的请求字节
# ═══════════════════════════════════════════════════════════════

class _CaptureServer(ThreadingHTTPServer):
    """假端点：收集出站请求 `(path, raw_body)` 供断言取字节。"""

    requests: list

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.requests = []


class _CapturingHandler(BaseHTTPRequestHandler):
    """只回一个 201 收据；把 (path, raw_body) 记在 server.requests 上。"""

    def do_POST(self):  # noqa: N802 - stdlib 接口名
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        getattr(self.server, "requests").append((self.path, raw))
        payload = json.dumps({
            "message_id": 1, "recipient": "测试B", "recipient_online": True,
        }).encode()
        self.send_response(201)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):  # noqa: A002 - stdlib 接口名；静默
        pass


@contextmanager
def _capture_endpoint():
    """本地假端点：返回 (server, base_url)，server.requests 收集出站请求。"""
    srv = _CaptureServer(("127.0.0.1", 0), _CapturingHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield srv, f"http://127.0.0.1:{srv.server_address[1]}"
    finally:
        srv.shutdown()
        srv.server_close()


def _run_cli(endpoint, *argv):
    """跑 CLI 子进程。

    HOME 指向空目录：CLI 会读 `~/.flute.yaml`，而开发机上的那份通常指向**另一台
    服务实例**并带着那把实例的 token。带错 token 的请求在 v5.0 会被判 401
    （「有凭据就只认凭据」——无效凭据不得静默降级成无凭据），本用例要验的是
    CLI 发出的 body 与端到端幂等，不该被机器上的历史配置左右。
    """
    env = dict(os.environ, FLUTE_ENDPOINT=endpoint)
    env.pop("FLUTE_TOKEN", None)
    env["HOME"] = _cli_home()
    return subprocess.run([sys.executable, CLI, "send", *argv],
                          cwd=REPO_ROOT, env=env, capture_output=True, text=True)


_CLI_HOME = None


def _cli_home() -> str:
    """一个没有 `.flute.yaml` 的干净 HOME（进程内复用）。"""
    global _CLI_HOME
    if _CLI_HOME is None:
        import tempfile
        _CLI_HOME = tempfile.mkdtemp(prefix="flute-cli-home-")
    return _CLI_HOME


# ═══════════════════════════════════════════════════════════════
#  ① 向后兼容 —— 不给键：body 逐字回到既有形状
# ═══════════════════════════════════════════════════════════════

def test_without_the_key_the_body_is_verbatim_the_legacy_shape():
    """`flute send` 不带 `--msg-id` ⇒ 出站 body **逐字**与改动前一致。"""
    with _capture_endpoint() as (srv, endpoint):
        proc = _run_cli(endpoint, "-f", LEGACY_BODY["from"], "-t", LEGACY_BODY["to"],
                        "-y", LEGACY_BODY["type"], LEGACY_BODY["content"])
    assert proc.returncode == 0, proc.stderr

    assert len(srv.requests) == 1, "一次调用只应产生一个出站请求"
    path, raw = srv.requests[0]
    assert path == "/api/v1/messages/to"

    # 逐字：与 CLI 自己的序列化（json.dumps 默认 ensure_ascii）字节相同
    assert raw.decode() == json.dumps(LEGACY_BODY)
    # 键集合与顺序都不动（老调用方的协议面零变化）
    assert list(json.loads(raw)) == ["from", "to", "content", "type"]
    assert CONTRACT_KEY not in json.loads(raw), "没给键就不许凭空造一个"


# ═══════════════════════════════════════════════════════════════
#  ② 加法 —— 给了键：原样出现在 body，字段名来自真源
# ═══════════════════════════════════════════════════════════════

def test_with_the_key_it_lands_verbatim_under_the_contract_field():
    """`--msg-id` 的值**原样**出现在出站 body，字段名 = 真源声明的键名。"""
    with _capture_endpoint() as (srv, endpoint):
        proc = _run_cli(endpoint, "-f", LEGACY_BODY["from"], "-t", LEGACY_BODY["to"],
                        "-y", LEGACY_BODY["type"], "--msg-id", "closure-1",
                        "带键消息")
    assert proc.returncode == 0, proc.stderr

    body = json.loads(srv.requests[0][1])
    expected = {**LEGACY_BODY, "content": "带键消息", CONTRACT_KEY: "closure-1"}
    assert body == expected
    # 加法：既有键一个不动，新键排在末尾
    assert list(body) == ["from", "to", "content", "type", CONTRACT_KEY]


def test_story_and_the_key_coexist_without_disturbing_each_other():
    """`--story` 与 `--msg-id` 并存：两个可选字段各就各位（纯加法）。"""
    with _capture_endpoint() as (srv, endpoint):
        proc = _run_cli(endpoint, "-f", LEGACY_BODY["from"], "-t", LEGACY_BODY["to"],
                        "-y", "task", "-s", "STORY-9", "--msg-id", "k-9", "两条可选")
    assert proc.returncode == 0, proc.stderr
    body = json.loads(srv.requests[0][1])
    assert body["story_id"] == "STORY-9"
    assert body[CONTRACT_KEY] == "k-9"


def test_the_field_name_comes_from_the_contract_not_a_local_copy():
    """真源对齐：CLI 的键名/旗标由 `delivery_ownership.idempotency_key` 派生。"""
    assert CONTRACT_KEY == "msg_id", "真源键名变了：本用例的旗标断言需同步复审"

    loader = importlib.machinery.SourceFileLoader("flute_cli_idem_under_test", CLI)
    module_spec = importlib.util.spec_from_loader(loader.name, loader)
    assert module_spec is not None
    module = importlib.util.module_from_spec(module_spec)
    loader.exec_module(module)

    assert module.IDEMPOTENCY_KEY == CONTRACT_KEY
    assert module.IDEMPOTENCY_FLAG == "--" + CONTRACT_KEY.replace("_", "-")
    assert module.IDEMPOTENCY_FLAG == "--msg-id"

    with open(CLI, encoding="utf-8") as f:
        text = f.read()
    assert "IDEMPOTENCY_KEY = _SPEC.idempotency_key_name()" in text, \
        "字段名必须读真源，不许自带第二份副本"


# ═══════════════════════════════════════════════════════════════
#  ③ 端到端 —— 同一键经 CLI 重投：服务端只落一条
# ═══════════════════════════════════════════════════════════════

def test_replaying_the_same_key_over_the_cli_leg_lands_once(client, db):
    """CLI 兜底腿重投（同 `--msg-id`）：只落一条、只写一笔幂等账。"""
    key = "cli-leg-retry-1"
    argv = ("-f", AGENT_A, "-t", NAME_B, "-y", "task", "--msg-id", key, "收尾重投")

    first = _run_cli(client.base, *argv)
    assert first.returncode == 0, first.stderr
    second = _run_cli(client.base, *argv)
    assert second.returncode == 0, second.stderr

    assert db.execute("SELECT COUNT(*) FROM flute_messages").fetchone()[0] == 1, \
        "同一 msg_id 只允许落一条 —— 键真的随 CLI 出了站"
    rows = db.execute("SELECT msg_id FROM flute_idempotency").fetchall()
    assert [r["msg_id"] for r in rows] == [key], "幂等账本记的就是 CLI 带的那个键"


# ═══════════════════════════════════════════════════════════════
#  ④ 自解释 —— 帮助文本说清用途
# ═══════════════════════════════════════════════════════════════

def test_help_documents_the_key_and_why_it_exists():
    """`flute send --help`：旗标可见，且说明「重投用同一个键」的用途。"""
    proc = subprocess.run([sys.executable, CLI, "send", "--help"],
                          cwd=REPO_ROOT, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    out = proc.stdout
    assert "--msg-id" in out
    assert "幂等" in out and "重投" in out
    # 用途说明带真源字段名 —— 模型读到就知道 body 里出现的是哪个键
    assert CONTRACT_KEY in out
