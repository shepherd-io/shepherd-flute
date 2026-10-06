"""投递归属 · Delivery Ownership（协议 v4.6.0）—— 协议层落地的验收用例

真源：`spec/protocol.yaml · delivery_ownership`；
契约说明：`docs/protocol.md` §七·六「投递归属」（含 §6.8 会话回执的加法字段）。

本文件只验两件事：

  ① **契约面**：版本升到 4.6.0，`delivery_ownership` 段随契约一起下发
     （`GET /api/v1/protocol` 与 WS 首帧 hello 同源 —— 同一个 `hello_payload()`），
     客户端读契约即可拿到「收尾谁写 / 哪类不能直发 / 幂等键是谁」。
  ② **回执面**：`conversation` 回执补两个**加法字段**（2xx 与 4xx 都在）：
     `msg_id` 原样回带（发送方对账 + 重投判定）、`awaiting` 由状态机派生。

加法纪律（卡片约束）：既有键一个不动；`FLUTE_TERMINAL_GATE=off` 时回执整体
不出现（逐字回到既有形状，由 test_convergence.py 的开关用例守卫）。
"""

import os
import subprocess
import sys

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B, REPO_ROOT
from protocol_spec import compute_fingerprint, get_spec

SPEC = get_spec()

#: 回执的**既有**键（v4.5 起就在线上的形状）—— 本卡只允许在其后加字段。
LEGACY_RECEIPT_KEYS = {
    "conversation_id", "last_type", "allowed_types",
    "closed", "closed_type", "feedback_remaining",
}

CLI = os.path.join(REPO_ROOT, "cli", "flute")


# ═══════════════════════════════════════════════════════════════
#  ① 契约面 —— 4.6.0 + delivery_ownership
# ═══════════════════════════════════════════════════════════════

def test_contract_carries_version_and_the_ownership_section(client):
    """`GET /api/v1/protocol`：版本 4.6.0，且含投递归属段（四件事齐全）。"""
    status, data = client.get("/protocol")
    assert status == 200, data

    assert data["protocol_version"] == "4.6.0"
    assert data["contract_fingerprint"] == SPEC.fingerprint

    own = data["delivery_ownership"]
    # 收尾单一写者 / 声明制 / 闭合型不可直发 / 幂等键必带 —— 四件缺一不可
    assert own["closure_writer"] == "framework"
    assert own["closure_via"] == "declaration"
    assert own["closed_types_scope"] == "declaration_only"
    assert own["idempotency_key"] == "msg_id"
    assert {r["name"] for r in own["rules"]} == {
        "single_writer", "declaration_only", "no_inference", "idempotent_key"}
    # 闭合型清单由类型表派生（不手写）；回执加法字段清单同源
    assert own["closed_types"] == SPEC.terminal_types()
    assert [f["name"] for f in own["receipt_fields"]] == SPEC.receipt_field_names()
    assert own["awaiting_derivation"] == "last_type==feedback"


def test_cli_reads_the_contract_and_shows_the_ownership_section(client):
    """客户端读契约（CLI `flute protocol`）：显示 4.6.0 且含投递归属段。"""
    env = dict(os.environ, FLUTE_ENDPOINT=client.base)
    proc = subprocess.run([sys.executable, CLI, "protocol"], cwd=REPO_ROOT, env=env,
                          capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    assert "4.6.0" in proc.stdout
    assert "投递归属" in proc.stdout
    assert "msg_id" in proc.stdout and "awaiting" in proc.stdout


def test_fingerprint_tracks_the_ownership_section():
    """指纹对新增段的**结构**敏感、对**文案**不敏感（与既有纪律同一把尺）。"""
    structured = dict(SPEC.raw)
    changed = {**SPEC.raw, "delivery_ownership": {
        **SPEC.delivery_ownership, "closure_writer": "model"}}
    assert compute_fingerprint(changed) != SPEC.fingerprint, "收尾写者变了，指纹必须动"
    assert compute_fingerprint(structured) == SPEC.fingerprint

    # 只改规则摘要（纯文案）→ 指纹不动：文案改动不是契约改动
    reworded = {**SPEC.raw, "delivery_ownership": {
        **SPEC.delivery_ownership,
        "rules": [{**r, "summary": r.get("summary", "") + "（换个说法）"}
                  for r in SPEC.delivery_ownership["rules"]]}}
    assert compute_fingerprint(reworded) == SPEC.fingerprint


# ═══════════════════════════════════════════════════════════════
#  ② 回执面 —— msg_id 原样回带 / awaiting 由状态机派生
# ═══════════════════════════════════════════════════════════════

def test_receipt_carries_msg_id_and_awaiting_along_the_cycle(client):
    """一条完整协作：回执里的 `awaiting` 跟着状态机走，`msg_id` 逐次对账。"""
    status, opened = client.send(AGENT_A, NAME_B, "起一条协作", "task", msg_id="own-open-1")
    assert status == 201, opened
    conv = opened["conversation_id"]
    assert opened["conversation"]["msg_id"] == "own-open-1"
    assert opened["conversation"]["awaiting"] is False

    # feedback ⇒ 会话在等对端 reply
    status, asked = client.send(AGENT_B, NAME_A, "有疑问", "feedback",
                                conversation_id=conv, msg_id="own-fb-1")
    assert status == 201, asked
    assert asked["conversation"]["msg_id"] == "own-fb-1"
    assert asked["conversation"]["awaiting"] is True

    # reply ⇒ 不再等
    status, answered = client.send(AGENT_A, NAME_B, "回答", "reply",
                                   conversation_id=conv, msg_id="own-reply-1")
    assert status == 201, answered
    assert answered["conversation"]["awaiting"] is False

    # deliver ⇒ 终态：不等待、已关闭
    status, delivered = client.send(AGENT_B, NAME_A, "交付", "deliver",
                                   conversation_id=conv, msg_id="own-deliver-1")
    assert status == 201, delivered
    assert delivered["conversation"]["msg_id"] == "own-deliver-1"
    assert delivered["conversation"]["awaiting"] is False
    assert delivered["conversation"]["closed"] is True


def test_refusal_receipt_carries_msg_id_too(client):
    """4xx 拒绝的回执同样回带 `msg_id` —— 发送方才知道该「重投哪一条」。"""
    status, opened = client.send(AGENT_A, NAME_B, "开场", "task")
    assert status == 201, opened
    conv = opened["conversation_id"]
    status, closed = client.send(AGENT_B, NAME_A, "交付", "deliver", conversation_id=conv)
    assert status == 201, closed

    status, data = client.send(AGENT_A, NAME_B, "关闭后再发", "feedback",
                               conversation_id=conv, msg_id="retry-after-close-1")
    assert status == 409, data
    assert data["code"] == "terminal_conversation"
    receipt = data["conversation"]
    assert receipt["msg_id"] == "retry-after-close-1"
    assert receipt["closed"] is True
    assert receipt["awaiting"] is False


def test_receipt_without_a_key_reports_an_empty_msg_id(client):
    """发送方未给键 ⇒ 字段仍在、值为空串（形状稳定，老客户端不受影响）。"""
    status, data = client.send(AGENT_A, NAME_B, "无键消息", "task")
    assert status == 201, data
    assert data["conversation"]["msg_id"] == ""
    assert data["conversation"]["awaiting"] is False


def test_receipt_additive_keys_are_exactly_the_declared_list(client):
    """真源守卫：回执里多出来的键 == `delivery_ownership.receipt_fields`（只此一份）。"""
    status, data = client.send(AGENT_A, NAME_B, "对账加法字段", "task")
    assert status == 201, data
    receipt = data["conversation"]
    added = set(receipt) - LEGACY_RECEIPT_KEYS
    assert added == set(SPEC.receipt_field_names()), (
        f"回执加法键 {sorted(added)} != 真源清单 {SPEC.receipt_field_names()}"
    )
    assert LEGACY_RECEIPT_KEYS <= set(receipt), "既有键一个都不许少"


def test_channel_path_receipt_carries_the_same_additive_fields(client):
    """频道路径与点对点同一套规则：回执的加法字段一并到位。"""
    dm = f"dm:{min(AGENT_A, AGENT_B)}:{max(AGENT_A, AGENT_B)}"
    status, data = client.post(f"/channels/{dm}/messages",
                               {"sender": AGENT_A, "content": "频道路径开场",
                                "type": "task", "msg_id": "ch-open-1"})
    assert status == 201, data
    receipt = data["conversation"]
    assert receipt["msg_id"] == "ch-open-1"
    assert receipt["awaiting"] is False


# ═══════════════════════════════════════════════════════════════
#  ③ 幂等重投 —— 同一 msg_id N 次 ⇒ 只落一条 + 只算一次状态
# ═══════════════════════════════════════════════════════════════

def _count(db, table):
    return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_same_msg_id_replayed_three_times_lands_once_and_is_audited(client, db):
    """同一 `msg_id` 重投 3 次：只落库一条、只推进一次状态、两次去重留痕。"""
    key = "closure-retry-1"
    status, first = client.send(AGENT_A, NAME_B, "收尾重投探针", "task", msg_id=key)
    assert status == 201, first

    for _ in range(2):
        status, again = client.send(AGENT_A, NAME_B, "收尾重投探针", "task", msg_id=key)
        assert status == 200, again
        assert again["duplicate"] is True
        assert again["message_id"] == first["message_id"]
        # 重复投递的回执同样摊开状态：发送方据此确认「我重投的是哪一条」
        assert again["conversation"]["msg_id"] == key
        assert again["conversation"]["awaiting"] is False

    assert _count(db, "flute_messages") == 1, "同一 msg_id 只允许落一条"
    assert _count(db, "flute_conversations") == 1, "状态只推进一次"
    audits = db.execute(
        "SELECT COUNT(*) FROM flute_convergence_audit WHERE reason_code = 'duplicate_message'"
    ).fetchone()[0]
    assert audits == 2, "每次重投留一笔去重痕迹（审计可对账）"
