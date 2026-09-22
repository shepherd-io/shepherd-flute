"""A2A v4.3 — `done` → `deliver` rename, non-breaking migration contract.

Rationale and migration rules: docs/protocol.md §6.1.1 (`deliver` 是主名，
`done` 是 deprecated 别名).

The rename is **terminology only**:
  * `deliver` is the primary name and must complete every flow `done` used to,
  * `done` stays accepted as a deprecated alias → the pre-rename suite
    (tests/test_a2a_state_machine.py) must keep passing **without touching its
    type strings**,
  * both names are ONE type in every state-machine judgement (transitions,
    closure detection, duplicate-request guard) → mixing them never produces a
    bogus "illegal transition",
  * the server stores the value **verbatim** — `done` stays `done`,
    `deliver` stays `deliver`.

Mirror of the §6.2 / §6.4 scenarios from the original suite, replayed with
`deliver`, plus the mixed-usage cases that only exist after the rename.
"""

import pytest

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B, conv_row, last_message

DELIVER = "deliver"
DONE = "done"  # deprecated alias


def open_conv(client, content, msg_type="request"):
    status, data = client.send(AGENT_A, NAME_B, content, msg_type)
    assert status == 201, f"expected 201, got {status}: {data}"
    return data["conversation_id"]


def reply(client, conv_id, content, msg_type, sender=AGENT_B, to=NAME_A):
    return client.send(sender, to, content, msg_type, conversation_id=conv_id)


# ═══════════════════════════════════════════════════════════════
#  ① `deliver` completes every flow `done` used to complete
# ═══════════════════════════════════════════════════════════════

def test_deliver_after_request_completes_feedback_reply_flow(client, db):
    """request → feedback → reply → deliver (the first-batch flow, renamed)."""
    conv_id = open_conv(client, "rename: 需要一份竞品分析")

    assert reply(client, conv_id, "覆盖哪几家竞品？", "feedback")[0] == 201
    assert conv_row(db, conv_id)["last_type"] == "feedback"

    assert reply(client, conv_id, "覆盖 A、B 两家即可", "reply",
                 sender=AGENT_A, to=NAME_B)[0] == 201
    assert conv_row(db, conv_id)["last_type"] == "reply"

    status, data = reply(client, conv_id, "交付：竞品分析已完成", DELIVER)
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == DELIVER
    # stored verbatim — no server-side canonicalisation
    assert last_message(db, conv_id)["msg_type"] == DELIVER


def test_deliver_after_task_completes_flow(client, db):
    """task → feedback → reply → deliver (regression flow, renamed)."""
    conv_id = open_conv(client, "rename: 写一份周报", msg_type="task")
    assert conv_row(db, conv_id)["msg_type"] == "task"

    assert reply(client, conv_id, "范围是？", "feedback")[0] == 201
    assert reply(client, conv_id, "仅本周", "reply", sender=AGENT_A, to=NAME_B)[0] == 201
    assert reply(client, conv_id, "交付：周报已发送", DELIVER)[0] == 201
    assert conv_row(db, conv_id)["last_type"] == DELIVER


def test_deliver_directly_after_request(client, db):
    """request → deliver: the终端闭环, no feedback round."""
    conv_id = open_conv(client, "rename: 直接交付")
    status, data = reply(client, conv_id, "交付：已完成", DELIVER)
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == DELIVER


def test_deliver_carries_failure_as_result(client, db):
    """`deliver` = 交付结果（含失败）—— 「用 deliver 交付一个 failed」不再自相矛盾。"""
    conv_id = open_conv(client, "rename: 请安排一次巡检")
    status, data = reply(client, conv_id, "交付：巡检未能执行，原因=目标主机不可达", DELIVER)
    assert status == 201, data
    msg = last_message(db, conv_id)
    assert msg["msg_type"] == DELIVER
    assert "未能" in msg["content"]


def test_deliver_closes_conversation(client, db):
    conv_id = open_conv(client, "rename: 闭环探测")
    assert reply(client, conv_id, "交付：完成", DELIVER)[0] == 201
    status, data = reply(client, conv_id, "再补一句", "feedback")
    assert status == 409
    assert "deliver" in data["reason"]


# ═══════════════════════════════════════════════════════════════
#  ② `deliver` is not a conversation opener (same as `done`)
# ═══════════════════════════════════════════════════════════════

@pytest.mark.parametrize("msg_type", [DELIVER, DONE])
def test_deliver_and_done_cannot_open_a_conversation(client, db, msg_type):
    status, data = client.send(AGENT_A, NAME_B, f"rename: 开启探测 {msg_type}", msg_type)
    assert status == 409
    # v4.4 归属校验（§L1）先于状态机拦下「无归属信息」的消息 —— 同样是 409，
    # 文案同样可执行，且**一样不落库**（不自动长出会话）。
    assert data["error"] in ("conversation_limit", "ownership_rejected"), data
    assert ("新对话只能用" in data["reason"]
            or "没有归属信息" in data["reason"]), data["reason"]
    assert db.execute("SELECT COUNT(*) FROM flute_conversations").fetchone()[0] == 0


# ═══════════════════════════════════════════════════════════════
#  ③ `done` alias: old code keeps working, byte-for-byte
# ═══════════════════════════════════════════════════════════════

def test_done_alias_still_closes_the_conversation(client, db):
    conv_id = open_conv(client, "rename: 别名兼容")
    status, data = reply(client, conv_id, "交付：已给出", DONE)
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == DONE
    assert last_message(db, conv_id)["msg_type"] == DONE


# ═══════════════════════════════════════════════════════════════
#  ④ Mixed usage — one type in every judgement, no bogus
#     "illegal transition"
# ═══════════════════════════════════════════════════════════════

@pytest.mark.parametrize("closer", [DELIVER, DONE])
def test_mixed_usage_closes_normally(client, db, closer):
    """feedback → reply → deliver and feedback → reply → done both close."""
    conv_id = open_conv(client, f"rename: 混用闭合 {closer}")
    assert reply(client, conv_id, "问题", "feedback")[0] == 201
    assert reply(client, conv_id, "回答", "reply", sender=AGENT_A, to=NAME_B)[0] == 201
    status, data = reply(client, conv_id, "交付：完成", closer)
    assert status == 201, data


@pytest.mark.parametrize("closed_by,after", [(DELIVER, DONE), (DONE, DELIVER)])
def test_closed_conversation_rejects_the_other_spelling(client, db, closed_by, after):
    """Whichever spelling closed the conversation, the other is also refused —
    `last_type == "done"` is treated exactly like `last_type == "deliver"`."""
    conv_id = open_conv(client, f"rename: 别名闭合后 {closed_by}")
    assert reply(client, conv_id, "交付：完成", closed_by)[0] == 201

    status, data = reply(client, conv_id, "再来一条", after)
    assert status == 409, f"{after} must not resurrect a closed conversation: {data}"
    assert data["error"] == "conversation_limit"


@pytest.mark.parametrize("closer", [DELIVER, DONE])
def test_alias_does_not_bypass_feedback_limit(client, db, closer):
    """3 feedback rounds then a delivery — the alias does not change counting."""
    conv_id = open_conv(client, f"rename: 反馈上限 {closer}", msg_type="task")
    for i in range(1, 4):
        assert reply(client, conv_id, f"问题 {i}", "feedback")[0] == 201
        assert reply(client, conv_id, f"回答 {i}", "reply",
                     sender=AGENT_A, to=NAME_B)[0] == 201
    assert reply(client, conv_id, "问题 4", "feedback")[0] == 409
    assert reply(client, conv_id, "交付：完成", closer)[0] == 201
    assert conv_row(db, conv_id)["feedback_count"] == 3


def test_deliver_is_not_accepted_as_a_query_answer(client, db):
    """`deliver` belongs to the collaborative flows only — `query` still closes
    on `answer` (the rename must not widen the transition table)."""
    conv_id = open_conv(client, "rename: 咨询探测", msg_type="query")
    status, data = reply(client, conv_id, "交付：15:00", DELIVER)
    assert status == 409
    assert "answer" in data["reason"]


# ═══════════════════════════════════════════════════════════════
#  ⑤ Duplicate-request guard sees `deliver` as a closer (§6.4 rule ②)
# ═══════════════════════════════════════════════════════════════

@pytest.mark.parametrize("closer", [DELIVER, DONE])
def test_duplicate_guard_releases_after_delivery(client, db, closer):
    """An unclosed request blocks a repeat; once closed by `deliver` (or its
    alias) the same content may be requested again."""
    content = f"rename: 重复需求闸门 {closer}"
    conv_id = open_conv(client, content)

    status, data = client.send(AGENT_A, NAME_B, content, "request")
    assert status == 409, "unclosed request must still block the duplicate"
    assert conv_id in data["reason"]

    assert reply(client, conv_id, "交付：已给出", closer)[0] == 201

    status, data = client.send(AGENT_A, NAME_B, content, "request")
    assert status == 201, f"re-request after delivery must succeed: {status} {data}"
    assert data["conversation_id"] != conv_id
