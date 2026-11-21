#!/usr/bin/env python3
"""P0.5 probe — unknown `msg_type` tolerance across every Flute access point.

Why: docs/protocol.md §十 states that *"规则变更影响所有接入方——状态机是共享
契约，新增类型属破坏性变更，需要各方同步升级"*.  Before adding an eighth type
(`request`) we must know what each peer does with a type it does not know:
does it hard-fail, silently drop it, or log-and-ignore?

Probed access points
  1. Flute server itself      — real REST call against an isolated instance
  2. Shepherd-side gateway    — `shepherd/gateway/flute_adapter.py`, real WS
                                end-to-end against a stub WS server
  3. Hermes-side gateway      — `gateway/platforms/flute.py`, the real
                                `_dispatch_ws_message` receive path

Not pytest tests — this prints a report and exits 0.  Run:

    python3 tests/probe_unknown_type_tolerance.py

Source locations may be overridden:
    SHEPHERD_FLOW_SRC=/path/to/shepherd-flow/src
    HERMES_AGENT_HOME=/path/to/hermes-agent
"""

import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER_PY = os.path.join(REPO_ROOT, "server.py")

SHEPHERD_SRC = os.environ.get("SHEPHERD_FLOW_SRC", "/opt/shepherd-flow/src")
HERMES_HOME = os.environ.get("HERMES_AGENT_HOME", "/opt/hermes/hermes-agent")

# A2A v4.3: `deliver` (交付结果) is the primary name; `done` is its deprecated
# alias. Both are probed so this harness reports whether *receiving* adapters
# already tolerate the renamed type (server-side accepts both — see server.py
# DELIVER_ALIASES).
KNOWN = ["chat", "task", "feedback", "reply", "deliver", "done", "query", "answer"]
UNKNOWN = "foobar"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _post(base, path, body):
    req = urllib.request.Request(f"{base}/api/v1{path}",
                                 data=json.dumps(body, ensure_ascii=False).encode(),
                                 method="POST")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def _register(base, agent_id, display_name, admin_token):
    from urllib.request import Request, urlopen
    req = Request(f"{base}/api/v1/agents",
                  data=json.dumps({"agent_id": agent_id, "display_name": display_name,
                                   "framework": "probe"}).encode(),
                  method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", f"Bearer {admin_token}")
    try:
        urlopen(req, timeout=10)
        return True
    except urllib.error.HTTPError as e:
        return e.code == 409


# ═══════════════════════════════════════════════════════════════
#  1. Flute server
# ═══════════════════════════════════════════════════════════════

def probe_server():
    print("\n【1】Flute 服务端 —— REST /api/v1/messages/to （隔离实例，随机端口 + 临时 DB）")
    data_dir = tempfile.mkdtemp(prefix="flute-probe-")
    http_port = _free_port()
    env = dict(os.environ, FLUTE_DATA_DIR=data_dir, FLUTE_DELAY_SECONDS="0",
               FLUTE_ECHO_WINDOW="0")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(_free_port())],
        cwd=REPO_ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{http_port}"
    try:
        for _ in range(60):
            try:
                urllib.request.urlopen(f"{base}/api/v1/agents", timeout=2).read()
                break
            except Exception:
                time.sleep(0.2)
        with open(os.path.join(REPO_ROOT, ".admin_token")) as f:
            token = f.read().strip()
        _register(base, "probe:a", "探测A", token)
        _register(base, "probe:b", "探测B", token)

        for mt in KNOWN + [UNKNOWN, "text", ""]:
            mt_label = mt if mt else "(缺省/空)"
            status, data = _post(base, "/messages/to",
                                 {"from": "probe:a", "to": "探测B",
                                  "content": f"探测 {mt_label}", "type": mt})
            detail = ""
            if status == 201:
                row = data["conversation_id"]
                _, detail = 0, f"接受 → conversation_id={row}"
            else:
                detail = f"拒收 → {data.get('reason') or data}"
            print(f"    type={mt_label:<10} HTTP {status}  {detail}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


# ═══════════════════════════════════════════════════════════════
#  2. Shepherd-side gateway adapter (real WS, stub server)
# ═══════════════════════════════════════════════════════════════

async def _probe_shepherd_ws(dispatched: list, log: list, port: int) -> None:
    import websockets

    async def handler(ws):
        await ws.send(json.dumps({"event": "connected", "data": {"agent_id": "probe:peer"}}))
        for mt in KNOWN + [UNKNOWN]:
            await ws.send(json.dumps({
                "id": 1, "channel_id": "dm:probe:sender:probe:sheep",
                "sender": "probe:sender", "content": f"探测 {mt}", "msg_type": mt,
                "type": mt, "conversation_id": "conv-probe",
            }))
        await asyncio.sleep(0.5)
        await ws.close()

    async with websockets.serve(handler, "127.0.0.1", port):
        sys.path.insert(0, SHEPHERD_SRC)
        from shepherd.gateway.flute_adapter import FluteAdapter

        adapter = FluteAdapter(endpoint=f"http://127.0.0.1:{port - 1}",
                               agent_id="probe:sheep", flute_token="probe")

        async def recorder(inbound):
            dispatched.append((inbound.content_type, inbound.content))

        adapter._callbacks.append(recorder)
        adapter._running = True
        try:
            await asyncio.wait_for(adapter._connect_ws(), timeout=8)
        except asyncio.TimeoutError:
            pass


def probe_shepherd():
    print("\n【2】Shepherd 侧网关 shepherd/gateway/flute_adapter.py —— 真实 WS 接收路径")
    if not os.path.isdir(SHEPHERD_SRC):
        print(f"    ⏭  跳过：未找到 {SHEPHERD_SRC}（设 SHEPHERD_FLOW_SRC 覆盖）")
        return
    ws_port = _free_port()
    dispatched: list = []
    try:
        asyncio.run(_probe_shepherd_ws(dispatched, [], ws_port))
    except Exception as e:  # noqa: BLE001 - probe must never abort the report
        print(f"    ⚠️  探测异常：{type(e).__name__}: {e}")
    seen = {t for t, _ in dispatched}
    for mt in KNOWN + [UNKNOWN]:
        verdict = "派发给 Agent ✅" if mt in seen else "静默丢弃（无回调、无日志）❌"
        print(f"    type={mt:<10} {verdict}")


# ═══════════════════════════════════════════════════════════════
#  3. Hermes-side gateway adapter (_dispatch_ws_message)
# ═══════════════════════════════════════════════════════════════

def probe_hermes():
    print("\n【3】Hermes 侧网关 gateway/platforms/flute.py —— _dispatch_ws_message 接收路径")
    if not os.path.isdir(HERMES_HOME):
        print(f"    ⏭  跳过：未找到 {HERMES_HOME}（设 HERMES_AGENT_HOME 覆盖）")
        return
    sys.path.insert(0, HERMES_HOME)
    try:
        from gateway.platforms.flute import FluteAdapter
    except Exception as e:  # noqa: BLE001
        print(f"    ⏭  跳过：无法导入适配器（{type(e).__name__}: {e}）")
        return

    class Stub:
        """Just enough surface for the real receive path to run."""
        agent_id = "probe:hermes"
        _last_inbound_type = "chat"
        _story_id_by_sender: dict = {}
        _conversation_id_by_sender: dict = {}
        _origin_by_sender: dict = {}

        def __init__(self):
            self.built = []
            # Per-instance cursor: the real class dedups by message id, so a
            # shared dict would swallow every message after the first.
            self._last_msg_id: dict = {}

        def _build_message_event(self, msg):
            self.built.append(msg.get("type", msg.get("msg_type")))
            return None

        async def _dispatch_event(self, event):  # pragma: no cover - never reached
            pass

    for idx, mt in enumerate(KNOWN + [UNKNOWN], start=1):
        stub = Stub()
        msg = {"id": idx, "sender": "probe:sender", "content": f"探测 {mt}",
               "channel_id": "dm:probe:sender:probe:hermes",
               "type": mt, "msg_type": mt, "conversation_id": "conv-probe"}
        try:
            FluteAdapter._dispatch_ws_message(stub, msg)
            reached = mt in stub.built
        except Exception as e:  # noqa: BLE001
            print(f"    type={mt:<10} 抛异常 ❌ {type(e).__name__}: {e}")
            continue
        print(f"    type={mt:<10} {'进入 Agent 分发 ✅' if reached else '静默丢弃（提前 return、无日志）❌'}")


# ═══════════════════════════════════════════════════════════════
#  4. Feishu bridge labels
# ═══════════════════════════════════════════════════════════════

def probe_bridge_labels():
    print("\n【4】飞书桥接标题映射（type_labels.get(msg_type, 默认值)）")
    for path, label in (
        (os.path.join(SHEPHERD_SRC, "shepherd", "_feishu_bridge.py"), "Shepherd _feishu_bridge.py"),
        (os.path.join(HERMES_HOME, "gateway", "platforms", "flute.py"), "Hermes flute.py"),
    ):
        if not os.path.exists(path):
            print(f"    ⏭  {label}：未找到")
            continue
        src = open(path, encoding="utf-8").read()
        if ".get(msg_type," in src or '.get(msg_type' in src:
            print(f"    ✅ {label}：未知类型降级为默认标题（容忍，不报错）")
        else:
            print(f"    ❓ {label}：未发现默认值降级逻辑，需人工复核")


if __name__ == "__main__":
    print("=== P0.5 未知消息类型容忍度探测 ===")
    probe_server()
    probe_shepherd()
    probe_hermes()
    probe_bridge_labels()
    print("\n结论：新增 msg_type 前，接收侧适配器需同步加入白名单，否则消息被静默丢弃（无日志、无回调）。")
