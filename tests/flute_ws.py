"""极简 WebSocket 客户端（测试用）· minimal WS helper for the Flute test suite
================================================================================

协议协商（v4.4）走 WebSocket：服务端连接首帧下发 ``hello``，客户端回
``hello_ack``，服务端回报 ``protocol_status``。REST 客户端（conftest.FluteClient）
碰不到这条链路，所以这里补一个只够测试用的 WS 客户端。

用法：
    token = issue_token(client, "probe:a", "探针A")
    first, status = ws_session(client, token, ack={"adapter_name": ...})
"""

import asyncio
import json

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
