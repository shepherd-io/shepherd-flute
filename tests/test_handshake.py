"""握手 · 差集回算 · 老客户端宽容（走真实 WebSocket）
=========================================================================

验收对照（S2 卡 §验收标准）：
  * 服务端连接首帧下发 ``hello{protocol_version, message_types[], state_machine,
    deprecated_aliases[], contract_fingerprint}``
  * 客户端 ``hello_ack`` → 服务端**回算差集**并回报 ``protocol_status``
  * ``extra_types`` 方向正确（客户端自称支持而服务端没有 → 是服务端旧了）
  * ``change_class`` L0–L3 与 ``status`` 映射正确（L0→ok / L1→adapter_stale /
    L2·L3→breaking），``fix_hint`` 非空且点名缺失类型
  * 老客户端（不握手）→ 退化为旧行为、服务端记录「未协商」、**不得报错**
  * hello 帧本身不得弄坏既有适配器（Hermes / Shepherd 的解析规则）
"""

import itertools
import json

import pytest

from conftest import AGENT_A, NAME_A
from protocol_spec import get_spec

import flute_ws as ws

pytest.importorskip("websockets")

SPEC = get_spec()
_fresh = itertools.count(1)


@pytest.fixture
def identity(client):
    """每次唯一的客户端身份：(agent_id, flute_token, display_name)。"""
    n = next(_fresh)
    agent_id = f"probe:{n}"
    display = f"探针{n}"
    return agent_id, ws.issue_token(client, agent_id, display), display


def _protocol_of(client, agent_id):
    status, data = client.get("/agents")
    assert status == 200, data
    for agent in data:
        if agent["agent_id"] == agent_id:
            return agent["protocol"]
    raise AssertionError(f"agent {agent_id} not in directory: {data}")


def _ok_ack(claimed=None, fingerprint=None, version=None, nested=True):
    return ws.hello_ack(
        adapter_name="probe",
        adapter_version="9.9.9",
        protocol_version=version or SPEC.version,
        contract_fingerprint=fingerprint or SPEC.fingerprint,
        claimed_types=claimed or SPEC.message_type_names(),
        nested=nested,
    )


# ═══════════════════════════════════════════════════════════════
#  ① 连接首帧 = connected + hello
# ═══════════════════════════════════════════════════════════════

def test_connected_first_frame_carries_hello(client, ws_url, identity):
    agent_id, token, _display = identity
    first, _ = ws.ws_session(ws_url, token)
    assert first["event"] == "connected"
    data = first["data"]
    assert data["agent_id"] == agent_id

    hello = data["hello"]
    assert hello["protocol_version"] == SPEC.version
    assert hello["contract_fingerprint"] == SPEC.fingerprint
    assert [t["name"] for t in hello["message_types"]] == SPEC.message_type_names()
    assert hello["state_machine"]["openers"] == SPEC.openers
    assert hello["state_machine"]["transitions"] == SPEC.transitions
    assert hello["deprecated_aliases"] == [
        {"alias": "done", "canonical": "deliver", "since": "4.3.0"}
    ]
    assert hello["required_fields"] == ["to", "content"]
    assert hello["handshake"]["ack_event"] == "hello_ack"
    assert hello["handshake"]["status_event"] == "protocol_status"


def test_hello_frame_is_invisible_to_existing_adapters(client, ws_url, identity):
    """既有适配器（Hermes / Shepherd）对首帧的解析规则必须仍然安全：
    - Hermes: ``msg_id = msg.get("id", 0)`` → 0 <= last(0) → 直接 return
    - Shepherd: ``data.get("event") == "connected"`` → continue
    所以 hello 挂在既有 connected 帧里，而不是另发一帧新 event。
    """
    _, token, _display = identity
    first, _ = ws.ws_session(ws_url, token)

    # Hermes 规则：没有 id → 视为 0 → 早退（不会当消息处理）
    assert first.get("id") is None
    assert first.get("id", 0) <= 0
    # Shepherd 规则：event == connected → continue（不会走 msg_type 分支）
    assert first.get("event") == "connected"
    # 顶层没有 type/msg_type —— 即使某个适配器漏了上面两条，也不会从顶层读出消息类型
    assert "type" not in first and "msg_type" not in first
    # 既有字段仍在（老适配器打印 display_name 用）
    assert first["data"]["display_name"]


# ═══════════════════════════════════════════════════════════════
#  ② hello_ack → protocol_status（差集由服务端回算）
# ═══════════════════════════════════════════════════════════════

def test_matching_adapter_is_ok_and_silent(client, ws_url, identity):
    agent_id, token, _display = identity
    _, status_frame = ws.ws_session(ws_url, token, ack=_ok_ack())
    assert status_frame["event"] == "protocol_status"
    report = status_frame["data"]
    assert report["status"] == "ok"
    assert report["change_class"] == "L0"
    assert report["missing_types"] == [] and report["extra_types"] == []
    assert report["responsibility"] == "none"
    assert "session_injection" not in report          # 正常状态不占 token
    assert report["adapter_version"] == "9.9.9"

    # 落库 + 运维可见
    protocol = _protocol_of(client, agent_id)
    assert protocol["status"] == "ok"
    assert protocol["negotiated"] is True
    assert protocol["adapter_name"] == "probe"
    assert protocol["adapter_version"] == "9.9.9"
    assert protocol["contract_fingerprint"] == SPEC.fingerprint


def test_missing_types_are_computed_server_side(client, ws_url, identity):
    agent_id, token, _display = identity
    # 一个「改了 request 之前」的旧适配器：会发 done，但不知道新主名 deliver
    claimed = ["chat", "task", "feedback", "reply", "query", "answer", "done"]
    _, status_frame = ws.ws_session(
        ws_url, token, ack=_ok_ack(claimed=claimed, fingerprint="sha256:stale", version="4.1.0")
    )
    report = status_frame["data"]
    assert report["status"] == "breaking"
    assert report["missing_types"] == ["deliver", "request"]
    assert report["extra_types"] == []
    assert report["responsibility"] == "adapter"
    # 该客户端用了 done 路径，而 4.3.0 的「别名改主名」正是落在它已使用的路径上
    # → 设计 v1.1 §三 规则 3 = L2；§四：能跑但可能算错 → 硬失败（status=breaking）。
    # 注意：跟上改名的适配器会带当前指纹 → 直接 L0 短路，不会误报。
    assert report["change_class"] == "L2"
    assert "升级适配器" in report["fix_hint"]
    for t in report["missing_types"]:                  # 验收 4：fix_hint 点名缺失类型
        assert t in report["fix_hint"]
    assert report["session_injection"].startswith("[flute-adapter] status=breaking")
    assert report["diagnose_url"].startswith("/api/v1/diagnose?adapter=probe")

    protocol = _protocol_of(client, agent_id)
    assert protocol["missing_types"] == ["deliver", "request"]
    assert protocol["negotiated"] is True


def test_client_that_declares_deliver_is_not_missing_done(client, ws_url, identity):
    """声明主名即覆盖其别名（deliver ⇒ 也认 done），不制造假缺失。"""
    _, token, _display = identity
    claimed = ["chat", "task", "request", "feedback", "reply", "deliver", "query", "answer"]
    _, status_frame = ws.ws_session(ws_url=ws_url, token=token, ack=_ok_ack(claimed=claimed))
    report = status_frame["data"]
    assert report["missing_types"] == []
    assert report["status"] == "ok"


def test_extra_types_blame_the_server_not_the_client(client, ws_url, identity):
    """客户端自称支持但服务端没有 → 服务端旧了（责任方向必须双向可报）。"""
    agent_id, token, _display = identity
    claimed = SPEC.message_type_names() + ["broadcast"]
    _, status_frame = ws.ws_session(
        ws_url, token, ack=_ok_ack(claimed=claimed, fingerprint="sha256:future", version="9.9.9")
    )
    report = status_frame["data"]
    assert report["extra_types"] == ["broadcast"]
    assert report["status"] == "server_stale"
    assert report["responsibility"] == "server"
    assert "服务端旧了" in report["fix_hint"]
    assert 'extra=["broadcast"]' in report["session_injection"]

    protocol = _protocol_of(client, agent_id)
    assert protocol["extra_types"] == ["broadcast"]
    assert protocol["responsibility"] == "server"


def test_flat_hello_ack_is_accepted_too(client, ws_url, identity):
    _, token, _display = identity
    _, status_frame = ws.ws_session(ws_url, token, ack=_ok_ack(nested=False))
    assert status_frame["data"]["status"] == "ok"


def test_http_protocol_endpoint_publishes_the_negotiation_vocabulary(client):
    """状态取值域与映射随服务端下发 —— 适配器（与 S3 的 /agents）不必自己写一份。"""
    status, payload = client.get("/protocol")
    assert status == 200, payload
    neg = payload["negotiation"]
    assert [s["name"] for s in neg["status_values"]] == SPEC.status_values()
    assert neg["change_class_status"] == SPEC.change_class_status_map()
    assert neg["status_precedence"] == SPEC.status_precedence()
    assert neg["change_class_status"]["L2"] == "breaking"
    assert neg["change_class_status"]["L3"] == "breaking"


def test_hello_ack_without_claimed_types_is_not_silently_tolerated(client, ws_url, identity):
    """握手了但没声明类型 → 不能假装一切正常（否则又回到「两头都软」）。"""
    _, token, _display = identity
    ack = {"event": "hello_ack", "data": {"adapter_name": "probe", "adapter_version": "0.1.0"}}
    _, status_frame = ws.ws_session(ws_url, token, ack=ack)
    report = status_frame["data"]
    assert report["claims_declared"] is False
    assert report["missing_types"] == sorted(SPEC.message_type_names())
    # 未声明 = 保守视为「全都用」，且版本未知 → 连最老的传输变更也视为未采纳
    # → L3 / breaking（保守判定宁可喊重，不能假装正常）
    assert report["change_class"] == "L3"
    assert report["status"] == "breaking"


def test_changed_but_not_missing_reports_adapter_stale(client, ws_url, identity):
    """类型集双向一致但指纹不同 → L1（扩展性差异），不喊缺类型，也不是 ok。"""
    _, token, _display = identity
    claimed = SPEC.message_type_names()
    _, status_frame = ws.ws_session(
        ws_url, token, ack=_ok_ack(claimed=claimed, fingerprint="sha256:other", version="4.3.0")
    )
    report = status_frame["data"]
    assert report["status"] == "adapter_stale"
    assert report["change_class"] == "L1"
    assert report["missing_types"] == [] and report["extra_types"] == []
    assert report["responsibility"] == "none"
    assert report["fix_hint"].strip()


# ═══════════════════════════════════════════════════════════════
#  ③ 老客户端：不握手也不报错，但服务端记账
# ═══════════════════════════════════════════════════════════════

def test_old_client_without_handshake_is_recorded_not_rejected(client, ws_url, identity):
    agent_id, token, display = identity
    first, status_frame = ws.ws_session(ws_url, token)   # 只看首帧就断开，不回 hello_ack
    assert first["event"] == "connected"
    assert status_frame is None

    protocol = _protocol_of(client, agent_id)
    assert protocol["status"] == "unnegotiated"
    assert protocol["negotiated"] is False
    assert protocol["adapter_version"] == ""

    # 老客户端照旧能收发（旧路径不被破坏）
    status, data = client.send(AGENT_A, display, "老客户端探测", "chat")
    assert status == 201, data                       # 旧路径必须继续通


def test_reconnect_without_ack_drops_the_previous_claims(client, ws_url, identity):
    """能力声明属于「一次连接」：新连接没握手 → 回到未协商（不沿用上一次）。"""
    agent_id, token, _display = identity
    ws.ws_session(ws_url, token, ack=_ok_ack())
    assert _protocol_of(client, agent_id)["negotiated"] is True

    ws.ws_session(ws_url, token)  # 重连但不握手
    protocol = _protocol_of(client, agent_id)
    assert protocol["negotiated"] is False
    assert protocol["status"] == "unnegotiated"
    # 历史声明仍保留供运维查看
    assert protocol["adapter_name"] == "probe"
    assert protocol["adapter_version"] == "9.9.9"


def test_handshake_does_not_disturb_message_pumping(client, ws_url, identity):
    """握手流程不能破坏既有的消息投递（WS 既要能收也要能发）。"""
    agent_id, token, display = identity
    first, status_frame = ws.ws_session(ws_url, token, ack=_ok_ack())
    assert status_frame["data"]["status"] == "ok"
    status, data = client.send(AGENT_A, display, "投递探测", "chat")
    assert status == 201, data
    assert data["recipient"] == display
