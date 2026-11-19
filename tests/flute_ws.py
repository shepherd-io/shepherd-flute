"""极简 WebSocket 客户端（测试用）· minimal WS helper for the Flute test suite
================================================================================

协议协商（v4.4）走 WebSocket：服务端连接首帧下发 ``hello``，客户端回
``hello_ack``，服务端回报 ``protocol_status``。REST 客户端（conftest.FluteClient）
碰不到这条链路，所以这里补一个只够测试用的 WS 客户端。

用法：
    token = issue_token(client, "probe:a", "探针A")
    first, status = ws_session(client, token, ack={"adapter_name": ...})

两档：
  * ``ws_session``   —— 一次性会话（连接 → 收首帧 → 可选握手 → 断开）
  * ``WsLiveClient`` —— **常驻连接探针**（v4.6）：连接活在后台事件循环里，
    可以做「连上 → 走 HTTP 发消息 → 收帧 → 断开 → 重连」这类跨步骤用例
    （断连不丢 / 重连即可用 / 双向健康检查都要它）。
"""

import asyncio
import json
import queue
import threading
import time

#: 握手回报的事件名（与 protocol_spec / 服务端一致）；这里复制常量而不是 import，
#: 是为了让本测试助手保持「纯客户端」——不依赖服务端包的导入路径。
PROTOCOL_STATUS_EVENT = "protocol_status"
#: 等 protocol_status 时最多向后看多少帧（重连补投的待收消息可能排在前面）。
_MAX_HANDSHAKE_FRAMES = 20

try:  # websockets >= 13 的新 asyncio 实现
    from websockets.asyncio.client import connect as _connect
except ImportError:  # pragma: no cover - 老版本回落
    from websockets import connect as _connect


def ws_endpoint(client) -> str:
    """从 REST base 推出 WS 端点（**生产约定**：WS 端口 = HTTP 端口 + 1）。

    注意：测试夹具用随机空闲端口起 WS，所以测试请用 conftest 的 ``ws_url``
    夹具，别用本函数（那是服务端默认约定，不是夹具约定）。
    """
    hostport = client.base.split("//", 1)[1]
    host, port = hostport.rsplit(":", 1)
    return f"ws://{host}:{int(port) + 1}/ws"


def issue_token(client, agent_id: str, display_name: str) -> str:
    """用动态 join token 造一个可握手的客户端身份（本机免 admin token）。"""
    status, data = client.post(
        "/tokens/generate", {"agent_id": agent_id, "display_name": display_name}
    )
    assert status == 201, f"token generate failed: {status} {data}"
    return data["flute_token"]


def ws_session(ws_url: str, token: str, ack=None, hold: float = 0.0, timeout: float = 8.0):
    """连接 → 收首帧（connected + hello）→ 可选回 hello_ack → 收协议回报。

    返回 ``(first_frame, status_frame_or_None)``。

    注意：``protocol_status`` **不一定**是第二帧。重连时服务端会先补投
    上次未送达的待收消息（裸消息帧，没有 ``event`` 键），所以这里按事件名
    向后扫描 —— 真实适配器同样是按 ``event`` 分发，不是按帧序号。
    """
    url = f"{ws_url}?token={token}"

    async def _run():
        async with _connect(url) as ws:
            first = json.loads(await asyncio.wait_for(ws.recv(), timeout))
            second = None
            if ack is not None:
                await ws.send(json.dumps(ack, ensure_ascii=False))
                for _ in range(_MAX_HANDSHAKE_FRAMES):
                    frame = json.loads(await asyncio.wait_for(ws.recv(), timeout))
                    if isinstance(frame, dict) and frame.get("event") == PROTOCOL_STATUS_EVENT:
                        second = frame
                        break
            if hold:
                await asyncio.sleep(hold)
            return first, second

    return asyncio.run(_run())


def hello_ack(adapter_name: str, adapter_version: str, protocol_version: str,
              contract_fingerprint: str, claimed_types, nested: bool = True) -> dict:
    """构造一个 hello_ack 帧（默认嵌套形态）。"""
    body = {
        "adapter_name": adapter_name,
        "adapter_version": adapter_version,
        "protocol_version": protocol_version,
        "contract_fingerprint": contract_fingerprint,
        "claimed_types": list(claimed_types),
    }
    return {"event": "hello_ack", "data": body} if nested else body


class WsLiveClient:
    """常驻 WS 连接探针（v4.6 连接层用例用）。

    连接活在私有事件循环（后台线程）里，所以测试可以：

        c = WsLiveClient(ws_url, token)
        c.connect()
        first = c.next_frame(timeout=5)      # connected 帧
        ...走 HTTP 发一条消息 / 断开 / 重连...
        c.connect()                          # 重连
        frames = c.collect(3, timeout=5)
        c.close(); c.shutdown()

    收到的帧按原样进 ``frames`` 队列（FIFO），**不做任何过滤** ——
    用例要断言的是「服务端到底发了什么、发了几次」。
    """

    def __init__(self, ws_url: str, token: str, device_id: str | None = None):
        self.ws_url = ws_url
        self.token = token
        #: P2 多设备：带上 device_id 就是一个独立设备；不带就是老客户端（legacy）
        self.device_id = (device_id or "").strip() or None
        self.url = (f"{ws_url}?token={token}"
                    + (f"&device_id={self.device_id}" if self.device_id else ""))
        self.frames: "queue.Queue[dict]" = queue.Queue()
        self.closed_reason: str = ""
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True,
                                        name="ws-probe-loop")
        self._thread.start()
        self._ws = None
        self._frame_count = 0

    # ── lifecycle ────────────────────────────────────────
    def connect(self, timeout: float = 8.0):
        self.closed_reason = ""
        self._loop.call_soon_threadsafe(lambda: None)
        fut = asyncio.run_coroutine_threadsafe(self._connect(), self._loop)
        return fut.result(timeout)

    async def _connect(self):
        self._ws = await _connect(self.url)
        self._read_task = asyncio.create_task(self._read())
        return self._ws

    async def _read(self):
        try:
            async for raw in self._ws:
                self.frames.put(json.loads(raw))
                self._frame_count += 1
        except Exception as exc:  # 连接断开/客户端主动关 —— 记下来供用例断言
            self.closed_reason = f"{type(exc).__name__}: {exc}"
            self.frames.put({"_closed": self.closed_reason})
        else:
            self.closed_reason = "closed"
            self.frames.put({"_closed": "closed"})

    def close(self, timeout: float = 5.0):
        """优雅关闭（服务端会走 finally：摘连接、保队列）。"""
        if self._ws is None:
            return
        fut = asyncio.run_coroutine_threadsafe(self._close_ws(), self._loop)
        try:
            fut.result(timeout)
        except Exception:
            pass
        self._ws = None

    async def _close_ws(self):
        try:
            await self._ws.close()
        except Exception:
            pass

    def close_abruptly(self):
        """不握手直接掐断（模拟链路静默消失 / 探活判死后的被动关闭）。"""
        ws = self._ws
        self._ws = None
        if ws is None:
            return
        fut = asyncio.run_coroutine_threadsafe(self._abort(ws), self._loop)
        try:
            fut.result(5)
        except Exception:
            pass

    async def _abort(self, ws):
        transport = getattr(ws, "transport", None)
        try:
            if transport is not None:
                transport.abort()
        except Exception:
            pass

    def shutdown(self):
        try:
            self.close()
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)

    # ── frame access ─────────────────────────────────────
    def next_frame(self, timeout: float = 6.0, event: str | None = None):
        """取下一帧（可选只认某个 ``event``；无 event 的裸消息帧用 ``event=None``）。"""
        deadline = time.time() + timeout
        while True:
            remain = deadline - time.time()
            if remain <= 0:
                return None
            try:
                frame = self.frames.get(timeout=remain)
            except queue.Empty:
                return None
            if event is None:
                return frame
            if isinstance(frame, dict) and frame.get("event") == event:
                return frame

    def collect(self, timeout: float = 4.0) -> list:
        """把 ``timeout`` 窗口内到达的帧全部收走（先到先得，不做过滤）。"""
        out = []
        deadline = time.time() + timeout
        while True:
            remain = deadline - time.time()
            if remain <= 0:
                return out
            try:
                out.append(self.frames.get(timeout=remain))
            except queue.Empty:
                return out

    def drain(self):
        """丢弃已到达的帧（让后续断言只看新帧）。"""
        while True:
            try:
                self.frames.get_nowait()
            except queue.Empty:
                return

    def send_json(self, payload: dict, timeout: float = 5.0):
        """从探测连接发一帧（如 ``{"event": "ping"}``）。"""
        fut = asyncio.run_coroutine_threadsafe(
            self._ws.send(json.dumps(payload, ensure_ascii=False)), self._loop)
        return fut.result(timeout)

    def frame_count(self) -> int:
        return self._frame_count
