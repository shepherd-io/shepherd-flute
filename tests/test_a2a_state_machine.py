"""A2A state-machine contract tests for the Flute service.

Covers:
  * the eight message types and the transitions documented in docs/protocol.md §6
  * the `request` type added in v4.2 (protocol §6.1)
  * the duplicate-request guard (protocol §6.4 rule ②)

Run:  python3 -m pytest tests/ -v
"""

import json

import pytest

from conftest import AGENT_A, AGENT_B, AGENT_C, NAME_A, NAME_B, NAME_C, conv_row, last_message

REQUEST = "request"
ALL_TYPES = ["task", "request", "feedback", "reply", "done", "query", "answer", "chat"]


def open_conv(client, content="请给出本周的天气报告", msg_type=REQUEST,
              sender=AGENT_A, to=NAME_B):
    """Send the opening message of a conversation; return its conversation_id."""
    status, data = client.send(sender, to, content, msg_type)
    assert status == 201, f"expected 201, got {status}: {data}"
    return data["conversation_id"]


def reply(client, conv_id, content, msg_type, sender=AGENT_B, to=NAME_A):
    """Reply inside an existing conversation."""
    return client.send(sender, to, content, msg_type, conversation_id=conv_id)


# ═══════════════════════════════════════════════════════════════
#  §6.1 — the eight message types
# ═══════════════════════════════════════════════════════════════

def test_all_eight_types_are_recognised(client, db):
    """Every documented type is either accepted or refused with a *readable*
    reason — never an opaque error. Which types may open a conversation is the
    only difference."""
    openers = {"task", "request", "query", "chat"}
    for msg_type in ALL_TYPES:
        status, data = client.send(AGENT_A, NAME_B, f"类型探测 {msg_type}", msg_type)
        if msg_type in openers:
            assert status == 201, f"{msg_type} should open a conversation: {status} {data}"
        else:
            assert status == 409, f"{msg_type} must not open a conversation: {status} {data}"
            assert data.get("reason"), f"{msg_type} rejection lacks a readable reason"
            # v4.4 归属校验（§L1）比状态机更早一层：无归属信息 ⇒ 拒绝。
            # 是哪一层拒的不重要，重要的是**文案仍然可执行**、且没有落库。
            assert data["error"] in ("conversation_limit", "ownership_rejected"), data
            assert ("新对话只能用" in data["reason"]
                    or "没有归属信息" in data["reason"]), data["reason"]


def test_unknown_type_is_rejected_with_readable_reason(client, db):
    """An unknown/legacy type is refused (fail-safe) — and the refusal is a
    sentence an LLM can act on, not an error code."""
    status, data = client.send(AGENT_A, NAME_B, "未知类型", "foobar")
    assert status == 409
    assert data["error"] == "conversation_limit"
    assert "新对话只能用" in data["reason"]
    # Nothing must have been persisted for a refused message.
    assert db.execute("SELECT COUNT(*) FROM flute_conversations").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM flute_messages").fetchone()[0] == 0


# ═══════════════════════════════════════════════════════════════
#  §6.1/§6.2 — `request` opens a conversation
# ═══════════════════════════════════════════════════════════════

def test_request_opens_new_conversation(client, db):
    status, data = client.send(AGENT_A, NAME_B, "请帮我调研 deepseek 的定价", REQUEST)
    assert status == 201, data
    conv_id = data["conversation_id"]

    row = conv_row(db, conv_id)
    assert row is not None, "conversation row must exist"
    assert row["msg_type"] == REQUEST
    assert row["last_type"] == REQUEST
    assert row["initiator"] == AGENT_A

    msg = last_message(db, conv_id)
    assert msg["msg_type"] == REQUEST
    assert msg["sender"] == AGENT_A
    assert (msg["story_id"] or "") == "", "request must not require a story_id"


def test_request_with_story_id_is_persisted_but_not_required(client, db):
    """The protocol says `request` should not carry a story_id (the receiver
    creates the Story) — it is not a server-side gate, only a convention."""
    status, data = client.send(
        AGENT_A, NAME_B, "带 story 的需求", REQUEST, story_id="story-x"
    )
    assert status == 201, data
    assert last_message(db, data["conversation_id"])["story_id"] == "story-x"


# ═══════════════════════════════════════════════════════════════
#  §6.2 — request replies: feedback / done only
# ═══════════════════════════════════════════════════════════════

def test_request_accepts_feedback_then_reply_then_done(client, db):
    conv_id = open_conv(client, "需要一份竞品分析")

    status, data = reply(client, conv_id, "想问一下覆盖哪几家竞品？", "feedback")
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == "feedback"

    status, data = reply(client, conv_id, "覆盖 A、B 两家即可", "reply", sender=AGENT_A, to=NAME_B)
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == "reply"

    status, data = reply(client, conv_id, "交付：竞品分析已完成（附链接）", "done")
    assert status == 201, data
    assert conv_row(db, conv_id)["last_type"] == "done"


@pytest.mark.parametrize("bad_type", ["task", "query", "answer", "reply", REQUEST])
def test_request_rejects_illegal_reply_types(client, db, bad_type):
    conv_id = open_conv(client, f"非法回复探测 {bad_type}")
    status, data = reply(client, conv_id, "越权回复", bad_type)
    assert status == 409, f"{bad_type} should be refused on a request conversation"
    assert data["error"] == "conversation_limit"
    assert "request" in data["reason"] or "需求" in data["reason"], data["reason"]
    # State must not advance on a refused transition.
    assert conv_row(db, conv_id)["last_type"] == REQUEST


def test_done_after_request_delivers_failure_as_result(client, db):
    """`done` = deliver the outcome (success *or* failure), not "announce success"."""
    conv_id = open_conv(client, "请安排一次巡检")
    status, data = reply(client, conv_id, "交付：巡检未能执行，原因=目标主机不可达", "done")
    assert status == 201, data
    msg = last_message(db, conv_id)
    assert msg["msg_type"] == "done"
    assert "失败" in msg["content"] or "未能" in msg["content"]


def test_request_conversation_is_closed_after_done(client, db):
    conv_id = open_conv(client, "闭环探测")
    assert reply(client, conv_id, "交付：完成", "done")[0] == 201
    status, data = reply(client, conv_id, "再补一句", "feedback")
    assert status == 409
    assert "done" in data["reason"]


# ═══════════════════════════════════════════════════════════════
#  §6.4 rule ② — duplicate request guard (no time window)
# ═══════════════════════════════════════════════════════════════

def test_duplicate_request_rejected_while_unclosed(client, db):
    """Same peer, same content, earlier request still open → refused.

    ``FLUTE_ECHO_WINDOW=0`` in the harness disables the content-level echo layer
    (v5.2: the echo window is decoupled from the delivery delay), so this
    rejection can only come from the window-less duplicate guard."""
    content = "请给我一份服务器巡检报告"
    conv_id = open_conv(client, content)

    # Re-send as a *brand new* conversation (no conversation_id) — the in-session
    # state machine cannot catch this one; the guard must.
    status, data = client.send(AGENT_A, NAME_B, content, REQUEST)
    assert status == 409, f"duplicate request must be refused, got {status}: {data}"
    assert data["error"] == "conversation_limit"
    assert conv_id in data["reason"], "reason must name the unclosed conversation"
    assert "未闭合" in data["reason"]
    assert db.execute("SELECT COUNT(*) FROM flute_conversations").fetchone()[0] == 1


def test_duplicate_request_rejected_even_when_reusing_conversation_id(client, db):
    conv_id = open_conv(client, "重复需求（同会话）")
    status, data = reply(client, conv_id, "重复需求（同会话）", REQUEST,
                         sender=AGENT_A, to=NAME_B)
    assert status == 409
    assert "需求" in data["reason"]


def test_duplicate_request_ignores_whitespace_and_case(client, db):
    """Normalization: trim + collapse whitespace + lowercase."""
    open_conv(client, "Generate  a   STATUS report")
    status, data = client.send(AGENT_A, NAME_B, "  generate a status report  ", REQUEST)
    assert status == 409, f"normalized duplicate must be refused: {status} {data}"
    assert "未闭合" in data["reason"]


def test_same_content_allowed_after_conversation_closed(client, db):
    """A closed previous request does not block a legitimate re-request."""
    content = "请给出本周的天气报告"
    conv_id = open_conv(client, content)
    assert reply(client, conv_id, "交付：已给出", "done")[0] == 201

    status, data = client.send(AGENT_A, NAME_B, content, REQUEST)
    assert status == 201, f"re-request after close must succeed: {status} {data}"
    assert data["conversation_id"] != conv_id


def test_different_content_allowed_while_request_open(client, db):
    """Different content = new information → must not be blocked."""
    first = open_conv(client, "请调研方案 A")
    status, data = client.send(AGENT_A, NAME_B, "补充：同时调研方案 B", REQUEST)
    assert status == 201, f"different content must be allowed: {status} {data}"
    assert data["conversation_id"] != first


def test_duplicate_guard_is_scoped_per_peer_pair(client, db):
    """The guard keys on (sender, peer) — a third agent is not blocked."""
    content = "请给出本周的天气报告"
    open_conv(client, content)
    status, data = client.send(AGENT_C, NAME_B, content, REQUEST)
    assert status == 201, f"another sender must not be blocked: {status} {data}"


def test_duplicate_guard_is_directional(client, db):
    """Reverse direction is a different ordered pair → allowed."""
    content = "请给出本周的天气报告"
    open_conv(client, content)
    status, data = client.send(AGENT_B, NAME_A, content, REQUEST)
    assert status == 201, f"reverse direction must not be blocked: {status} {data}"


# ═══════════════════════════════════════════════════════════════
#  Regression — the pre-existing seven types keep their behaviour
# ═══════════════════════════════════════════════════════════════

def test_regression_task_flow(client, db):
    conv_id = open_conv(client, "写一份周报", msg_type="task")
    assert conv_row(db, conv_id)["msg_type"] == "task"

    assert reply(client, conv_id, "周报的范围是？", "feedback")[0] == 201
    assert reply(client, conv_id, "仅本周", "reply", sender=AGENT_A, to=NAME_B)[0] == 201
    assert reply(client, conv_id, "交付：周报已发送", "done")[0] == 201

    status, data = reply(client, conv_id, "补一句", "feedback")
    assert status == 409 and "done" in data["reason"]


def test_regression_query_flow(client, db):
    conv_id = open_conv(client, "现在几点了", msg_type="query")
    assert conv_row(db, conv_id)["msg_type"] == "query"

    assert reply(client, conv_id, "15:00", "answer")[0] == 201
    status, data = reply(client, conv_id, "再问一句", "answer")
    assert status == 409 and "answer" in data["reason"]


def test_regression_chat_bypasses_state_machine(client, db):
    status, data = client.send(AGENT_A, NAME_B, "FYI: 网关要重启了", "chat")
    assert status == 201, data
    # chat is not tracked: no conversation row may be created.
    assert db.execute("SELECT COUNT(*) FROM flute_conversations").fetchone()[0] == 0


def test_regression_feedback_limit_is_three(client, db):
    conv_id = open_conv(client, "反馈上限探测", msg_type="task")
    for i in range(1, 4):
        status, data = reply(client, conv_id, f"问题 {i}", "feedback")
        assert status == 201, f"feedback #{i} should be accepted: {status} {data}"
        assert reply(client, conv_id, f"回答 {i}", "reply",
                     sender=AGENT_A, to=NAME_B)[0] == 201
        assert conv_row(db, conv_id)["feedback_count"] == i

    status, data = reply(client, conv_id, "问题 4", "feedback")
    assert status == 409
    assert "上限" in data["reason"]


def test_regression_self_send_rejected(client):
    status, data = client.send(AGENT_A, NAME_A, "自己给自己", "task")
    assert status == 400
    assert "self" in json.dumps(data, ensure_ascii=False).lower()


def test_regression_unknown_recipient_rejected(client):
    status, data = client.send(AGENT_A, "不存在的对象", "你好", "task")
    assert status == 404
