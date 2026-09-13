"""投递能力预检 · delivery capability precheck（验收标准 3、5、6）
=========================================================================

协商模型说明：docs/protocol-negotiation.md（§五 投递能力预检 / §六 宽容但记账）。

> 「这一条若早就有，本次故障根本不会发生 —— 发送方一发出就会被告诉
>  「牧羊人的适配器不支持 request」。」

本文件走真实 HTTP（投递预检是服务端契约，不能只测纯函数）：
  * strict 类型不可投递 → 发送方立刻收到 409「对方收不到」，且**不落库**
  * legacy 类型 → 照投（老路径必须继续通）+ **记账**
  * 未协商 / 从未连接 → 完全旧行为，不得报错
  * 拒绝路径不产生会话（发送方修好适配器后可以原样重发）
"""

import itertools

import pytest

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B
from protocol_spec import get_spec

import flute_ws as ws

pytest.importorskip("websockets")

SPEC = get_spec()
_fresh = itertools.count(100)
_seq = itertools.count()

#: 一个「旧适配器」：认识 done，不认识新主名 deliver；不认识 request
LEGACY_CLAIMS = ["chat", "task", "feedback", "reply", "query", "answer", "done"]
ALL_BUT_CHAT = ["task", "request", "feedback", "reply", "deliver", "query", "answer", "done"]


def _content(tag):
    return f"{tag}-{next(_seq)}"


@pytest.fixture
def peer(client, ws_url, admin_token):
    """造一个接收方；``handshake(claimed=..., adapter=..., version=...)`` 让它握手。

    返回 ``(agent_id, display_name, handshake, touch)``。
    - ``handshake(...)`` 走真实 WS 握手并返回 protocol_status 负载
    - ``touch()`` 只连接不握手（老客户端行为）
    """
    n = next(_fresh)
    agent_id = f"peer:{n}"
    display = f"对端{n}"
    # 用 admin token 正式注册（老客户端也是先注册后连接）
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status == 201, data
    token = data["flute_token"]

    def handshake(claimed, adapter="hermes", version="1.0.0", fingerprint="sha256:stale",
                  protocol_version="4.1.0"):
        _, frame = ws.ws_session(ws_url, token, ack=ws.hello_ack(
            adapter, version, protocol_version, fingerprint, claimed))
        assert frame is not None
        return frame["data"]

    def touch():
        """连一次但不握手（老客户端行为）。"""
        first, _ = ws.ws_session(ws_url, token)
        return first

    return agent_id, display, handshake, touch


def _protocol_of(client, agent_id):
    status, data = client.get("/agents")
    assert status == 200
    for agent in data:
        if agent["agent_id"] == agent_id:
            return agent["protocol"]
    raise AssertionError(f"{agent_id} not found")


def _messages_with_content(db, content):
    return db.execute(
        "SELECT * FROM flute_messages WHERE content = ?", (content,)
    ).fetchall()


# ═══════════════════════════════════════════════════════════════
#  ① strict 类型不可投递 → 立刻回报发送方（不落库）
# ═══════════════════════════════════════════════════════════════

def test_strict_type_refusal_reaches_the_sender(client, db, peer):
    agent_id, display, handshake, _ = peer
    handshake(LEGACY_CLAIMS, version="1.0.0")

    content = _content("需要一份竞品分析")
    status, data = client.send(AGENT_A, display, content, "request")

    assert status == 409, data
    assert data["error"] == "undeliverable_type"
    assert "对方收不到" in data["reason"]
    assert "request" in data["reason"]
    assert display in data["reason"]
    assert data["recipient"] == display
    assert data["recipient_agent_id"] == agent_id
    assert data["recipient_adapter_version"] == "1.0.0"
    assert "request" in data["recipient_missing_types"]
    assert "升级" in data["fix_hint"] and "diagnose" in data["fix_hint"]

    # 不可投递 = 不落库、不建会话（发送方修好后可以原样重发）
    assert _messages_with_content(db, content) == []
    assert db.execute("SELECT COUNT(*) FROM flute_conversations").fetchone()[0] == 0


def test_retry_after_the_adapter_is_fixed_succeeds(client, db, peer):
    """同一条需求：适配器修好前被拒，修好后能正常发出。"""
    agent_id, display, handshake, _ = peer
    handshake(LEGACY_CLAIMS)
    content = _content("修复后重发")
    assert client.send(AGENT_A, display, content, "request")[0] == 409

    handshake(["chat", "task", "request", "feedback", "reply", "deliver",
               "query", "answer", "done"], version="2.0.0", fingerprint=SPEC.fingerprint,
              protocol_version=SPEC.version)
    status, data = client.send(AGENT_A, display, content, "request")
    assert status == 201, data
    assert len(_messages_with_content(db, content)) == 1


def test_strict_deliver_is_also_refused_for_a_stale_adapter(client, peer):
    """deliver 也是 strict（改名后的主名）—— 不认识它就会漏收交付结果。"""
    _, display, handshake, _ = peer
    # 会开启会话的 task 先通（legacy），随后用 deliver 收尾
    handshake(LEGACY_CLAIMS, version="1.0.0")
    status, data = client.send(AGENT_A, display, "交付路径探测", "task")
    assert status == 201, data
    conv = data["conversation_id"]

    status, data = client.send(AGENT_A, display, "交付：完成", "deliver", conversation_id=conv)
    assert status == 409, data
    assert data["error"] == "undeliverable_type"
    assert data["msg_type"] == "deliver"


def test_dm_channel_send_goes_through_the_same_precheck(client, peer):
    """点对点还有一条老的频道端点 —— 预检同样生效。"""
    agent_id, display, handshake, _ = peer
    handshake(LEGACY_CLAIMS, version="1.0.0")
    a, b = sorted([AGENT_A, agent_id])
    channel_id = f"dm:{a}:{b}"
    status, data = client.post(f"/channels/{channel_id}/messages", {
        "sender": AGENT_A, "content": "频道侧需求", "type": "request",
    })
    assert status == 409, data
    assert data["error"] == "undeliverable_type"


# ═══════════════════════════════════════════════════════════════
#  ② 历史类型：宽容投递 + 记账
# ═══════════════════════════════════════════════════════════════

def test_legacy_type_is_delivered_and_accounted(client, db, peer):
    agent_id, display, handshake, _ = peer
    # 声明里**没有** chat（chat 是历史类型 → 宽容）
    handshake(ALL_BUT_CHAT)

    status, data = client.send(AGENT_A, display, "FYI 通知", "chat")
    assert status == 201, data                        # 老路径必须继续通
    assert data["delivery_advisory"]["recipients"] == [agent_id]
    assert data["delivery_advisory"]["msg_type"] == "chat"

    protocol = _protocol_of(client, agent_id)
    assert protocol["undeliverable"] == {"chat": 1}
    assert protocol["undeliverable_total"] == 1


def test_ledger_accumulates_and_clears_once_declared(client, peer):
    agent_id, display, handshake, _ = peer
    handshake(ALL_BUT_CHAT)
    for _ in range(3):
        assert client.send(AGENT_A, display, "通知若干", "chat")[0] == 201
    assert _protocol_of(client, agent_id)["undeliverable"] == {"chat": 3}

    # 适配器升级后声明支持 chat → 该类型的账自动划掉
    handshake(ALL_BUT_CHAT + ["chat"], version="2.0.0")
    assert _protocol_of(client, agent_id)["undeliverable"] == {}


def test_protocol_status_carries_the_ledger_for_session_injection(client, peer):
    """⑤ 宽容但记账：账要能进「会话注入报告」（设计 §5.4 第 3 条）。"""
    _, display, handshake, _ = peer
    handshake(ALL_BUT_CHAT)
    assert client.send(AGENT_A, display, "通知一", "chat")[0] == 201
    assert client.send(AGENT_A, display, "通知二", "chat")[0] == 201

    report = handshake(ALL_BUT_CHAT)
    assert report["undeliverable"] == {"chat": 2}
    assert "undeliverable=2" in report["session_injection"]


def test_channel_broadcast_never_refuses_but_warns(client, db, peer):
    """频道广播不能因为一个成员旧就把全员的消息拒掉 —— 只提醒 + 记账。"""
    agent_id, display, handshake, _ = peer
    handshake(LEGACY_CLAIMS)

    status, data = client.post("/channels", {
        "id": f"precheck-{next(_seq)}", "name": "广播测试",
        "description": "precheck", "created_by": AGENT_A,
    })
    assert status in (200, 201), data
    channel_id = data["id"]
    for member in (AGENT_A, AGENT_B, agent_id):
        assert client.post(f"/channels/{channel_id}/members", {"agent_id": member})[0] in (200, 201)

    status, data = client.post(f"/channels/{channel_id}/messages", {
        "sender": AGENT_A, "content": "广播一条需求", "type": "request",
    })
    assert status == 201, data                       # 广播发出去了
    advisory = data.get("delivery_advisory")
    assert advisory and advisory["recipients"] == [agent_id]
    assert _protocol_of(client, agent_id)["undeliverable"] == {}   # request 是 strict → 不记账


# ═══════════════════════════════════════════════════════════════
#  ③ 老客户端：不协商也不报错（验收 6）
# ═══════════════════════════════════════════════════════════════

def test_never_connected_peer_keeps_the_old_behaviour(client, db, peer):
    agent_id, display, _handshake, _touch = peer     # 只领 token，从不连接
    status, data = client.send(AGENT_A, display, "老客户端需求", "request")
    assert status == 201, data
    assert "delivery_advisory" not in data


def test_connected_but_unnegotiated_peer_keeps_the_old_behaviour(client, peer):
    agent_id, display, _handshake, touch = peer
    touch()                                          # 连接但不回 hello_ack

    status, data = client.send(AGENT_A, display, "未协商也需要能收到", "request")
    assert status == 201, data
    assert "delivery_advisory" not in data

    protocol = _protocol_of(client, agent_id)
    assert protocol["status"] == "unnegotiated"
    assert protocol["negotiated"] is False


def test_unnegotiated_peer_is_reported_in_agents(client, peer):
    agent_id, _, _handshake, touch = peer
    touch()
    protocol = _protocol_of(client, agent_id)
    assert protocol["status"] == "unnegotiated"
    assert protocol["fix_hint"], "未协商要给运维一句可读的说明"


def test_unknown_recipient_name_still_404s(client):
    status, data = client.send(AGENT_A, "不存在的对端", "内容", "request")
    assert status == 404
    assert "not found" in data["error"]


def test_self_send_still_refused(client):
    status, data = client.send(AGENT_A, NAME_A, "给自己", "chat")
    assert status == 400
    assert "自己" in data["error"]


def test_sender_never_negotiated_is_not_itself_prechecked(client, peer):
    """预检只看**接收方**的能力；发送方自己没握手不影响发送。"""
    _, display, handshake, _ = peer
    handshake(SPEC.message_type_names())
    status, data = client.send(AGENT_B, display, "发送方未协商也要能发", "chat")
    assert status == 201, data


# ═══════════════════════════════════════════════════════════════
#  ④ 别名覆盖：预检 / 差集 / 记账必须是同一套语义
#     （真源 covered_types：声明主名即覆盖其别名，deliver ⇒ 也认 done）
# ═══════════════════════════════════════════════════════════════

ALL_MINUS_DONE = [t for t in SPEC.message_type_names() if t != "done"]   # 含主名 deliver


def test_precheck_uses_alias_coverage_not_raw_membership():
    """声明了主名 deliver（真源覆盖 done）→ 发 done 不算「不支持」。

    预检若按字面量判，就会出现自相矛盾：`/agents` 说 `status=ok missing=[]`，
    同时却给发送方发 `delivery_advisory` 并记一笔账。
    """
    assert "done" in SPEC.covered_types(["deliver"])          # 前提：真源确实覆盖
    assert SPEC.precheck_delivery("done", ALL_MINUS_DONE) == {
        "decision": "allowed", "deliverable": True, "account": False
    }
    assert SPEC.precheck_delivery("chat", ALL_MINUS_DONE) == {
        "decision": "allowed", "deliverable": True, "account": False
    }
    # 反过来不成立：声明旧别名 ≠ 认识新主名（否则「没跟上改名」的失配被掩盖）
    assert SPEC.precheck_delivery("deliver", ["done"])["decision"] == "refused_strict"


def test_precheck_and_handshake_diff_agree_for_every_claim_set():
    """不变式：预检与握手差集对「这个客户端支不支持该类型」必须结论一致。

    「支持」（不在 missing 里）→ 预检放行；「不支持」→ 按 tolerance 分档
    （strict 拒投 / legacy 宽容投递 + 记账）。两处若各自实现覆盖语义，就会出现
    「/agents 说 ok，却提醒发送方对方收不到」。这里把所有类型 × 典型声明集两两对拍。
    """
    claim_sets = [
        [],
        ["chat"],
        SPEC.message_type_names(),
        ALL_MINUS_DONE,                                           # 声明主名 deliver
        ["done"],                                                 # 只认旧别名
        ["chat", "task", "feedback", "reply", "query", "answer"],
        ["done", "chat", "task"],
    ]
    for claimed in claim_sets:
        missing = SPEC.evaluate_client(claimed_types=claimed)["missing_types"]
        for t in SPEC.message_type_names():
            decision = SPEC.precheck_delivery(t, claimed)
            if t not in missing:
                assert decision["decision"] == "allowed", (
                    f"声明 {claimed} 时 {t!r} 不在缺失集 {missing} 里，预检却判 {decision}"
                )
                continue
            expected = "refused_strict" if SPEC.is_strict(t) else "tolerated_legacy"
            assert decision["decision"] == expected, (
                f"声明 {claimed} 时 {t!r}：diff 说缺失，预检应判 {expected}，实得 {decision}"
            )
            assert decision["deliverable"] is (not SPEC.is_strict(t))
            assert decision["account"] is (not SPEC.is_strict(t))


def test_alias_covered_by_a_declared_main_name_is_not_accounted(client, peer):
    """同一条链路走真实 HTTP：声明 deliver 的接收方收到 done —— 不提醒、不记账。"""
    agent_id, display, handshake, _ = peer
    handshake(ALL_MINUS_DONE, version="9.9.9", fingerprint=SPEC.fingerprint,
              protocol_version=SPEC.version)          # 契约一致 → L0

    status, data = client.send(AGENT_A, display, "覆盖语义开场", "task")   # done 不是 opener
    assert status == 201, data
    conv = data["conversation_id"]

    status, data = client.send(AGENT_A, display, "覆盖语义交付", "done", conversation_id=conv)
    assert status == 201, data
    assert "delivery_advisory" not in data

    protocol = _protocol_of(client, agent_id)
    assert protocol["status"] == "ok"
    assert protocol["missing_types"] == []
    assert protocol["undeliverable"] == {}, "别名覆盖到了，就不该记账"
    assert protocol["undeliverable_total"] == 0


def test_the_ledger_converges_when_the_alias_is_covered_by_a_declared_main_name(client, peer):
    """账目收敛也按覆盖集：声明 deliver 后，done 那笔账自动划掉（不留历史噪音）。"""
    agent_id, display, handshake, _ = peer
    handshake(["chat", "task", "request", "feedback", "reply", "query", "answer"],
              version="1.0.0")                                    # 不认识 done/deliver
    status, data = client.send(AGENT_A, display, "收敛开场", "task")
    assert status == 201, data
    conv = data["conversation_id"]
    status, data = client.send(AGENT_A, display, "收敛交付", "done", conversation_id=conv)
    assert status == 201, data
    assert _protocol_of(client, agent_id)["undeliverable"] == {"done": 1}

    # 升级后声明主名 deliver（真源：主名覆盖别名 done）→ 账自动收敛
    handshake(ALL_MINUS_DONE, version="2.0.0")
    protocol = _protocol_of(client, agent_id)
    assert protocol["missing_types"] == []
    assert protocol["undeliverable"] == {}, "声明了覆盖集合里的类型，账就该划掉"

