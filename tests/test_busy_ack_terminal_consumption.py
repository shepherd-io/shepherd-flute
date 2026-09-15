"""busy-ack 占用终态回复槽（服务端侧）—— 防复发的可失败测试。

背景（2026-09-15 线上故障，`flute_messages` id 4414）：
  Hermes 网关的 busy-ack（正文「⚡ Interrupting current task…」）出站时**没有
  显式类型**，客户端按入站类型继承 → 以 **`answer`** 出站，并顺带继承了入站的
  `conversation_id`。服务端于是记 `query_replied=1 / last_type=answer`
  （**占位即闭合**），随后真正的业务答复被 409 conversation_limit 拒收 ——
  答案永远送不到，而状态机认为「已经回了」。

判据：**过程提示不是业务回复。** 它的正确类型是 `chat`（FYI：不参与状态机、
不校验、不计数）。
设计依据：docs/protocol.md §6.1（chat 完全不参与状态机）
（客户端侧对应改动：Hermes `gateway/platforms/flute.py` 的 `framework_hint`）

本文件从**服务端**钉两件事（防「改了但没改到点」）：
  ① 占位提示以 `chat` 进一个开着的 `query` 会话 → `query_replied` / `last_type` /
     `round_count` 一律不变，且真答复随后仍发得出去
  ② 对照（故障现场）：同样场景若以 `answer` 出站 → 回复槽被吃掉，真答复被 409 拒收
  ③ 并发同目标 query：两条各自独立 conversation，服务端不替任何一条静默闭合
"""

import pytest

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B, conv_row, last_message

#: 网关 busy-ack 的正文（与线上一致；本次只验类型与副作用，不验文案）
ACK = "⚡ Interrupting current task. I'll respond to your message shortly."


def open_query_conv(client, content="牧羊人咨询：请复审本周报告"):
    """牧羊人发出一条 query，开一条新会话。"""
    status, data = client.send(AGENT_A, NAME_B, content, "query")
    assert status == 201, f"expected 201, got {status}: {data}"
    return data["conversation_id"]


# ═══════════════════════════════════════════════════════════════
#  ① 占位提示（chat）零副作用
# ═══════════════════════════════════════════════════════════════

def test_busy_ack_sent_as_chat_consumes_nothing(client, db):
    """busy-ack 以 chat 出站：会话状态一个字段都不许动，真答复仍可发出。"""
    conv_id = open_query_conv(client)
    before = conv_row(db, conv_id)
    assert before is not None
    assert before["query_replied"] == 0
    assert before["last_type"] == "query"

    status, data = client.send(AGENT_B, NAME_A, ACK, "chat", conversation_id=conv_id)
    assert status == 201, f"chat 占位提示应被接受：{status} {data}"

    after = conv_row(db, conv_id)
    assert after["query_replied"] == before["query_replied"] == 0
    assert after["last_type"] == before["last_type"] == "query"
    assert after["round_count"] == before["round_count"]
    # 消息本身要落库（不是丢弃），但它是 chat
    assert last_message(db, conv_id)["msg_type"] == "chat"

    # 回复槽没被吃掉：真实业务答复照样发得出去（这就是本次故障的反面）
    status, data = client.send(AGENT_B, NAME_A, "真实答复：报告已复审", "answer",
                               conversation_id=conv_id)
    assert status == 201, f"真答复被拒说明占位提示吃掉了回复槽：{status} {data}"
    assert conv_row(db, conv_id)["query_replied"] == 1


# ═══════════════════════════════════════════════════════════════
#  ② 对照：以 answer 出站 = 故障现场（占位即闭合）
# ═══════════════════════════════════════════════════════════════

def test_answer_shaped_placeholder_closes_the_slot_and_blocks_the_real_answer(client, db):
    """修改前对照：占位提示若以 answer 出站 → 假闭合 + 真答复被 409 拒收。"""
    conv_id = open_query_conv(client, "牧羊人咨询：为什么没有回复")

    status, data = client.send(AGENT_B, NAME_A, ACK, "answer", conversation_id=conv_id)
    assert status == 201, f"占位 answer 会被接受 —— 这正是问题所在：{status} {data}"

    row = conv_row(db, conv_id)
    assert row["query_replied"] == 1        # 状态机认为「已回」
    assert row["last_type"] == "answer"

    # 真正的业务答复再也发不出去（线上 02:22:09 的 409 就是这一步）
    status, data = client.send(AGENT_B, NAME_A, "真实答复：报告已复审", "answer",
                               conversation_id=conv_id)
    assert status == 409, f"期望被拒（故障现场），实际 {status} {data}"
    assert data["error"] == "conversation_limit"


# ═══════════════════════════════════════════════════════════════
#  ③ 并发同目标 query：两条会话都留在服务端（不静默闭合任何一条）
# ═══════════════════════════════════════════════════════════════

def test_concurrent_queries_stay_separately_queryable(client, db):
    """12 秒内两条 query 各自开独立会话 —— 服务端不许替任何一条静默闭合。"""
    conv_a = open_query_conv(client, "第一条咨询")
    conv_b = open_query_conv(client, "第二条咨询")

    assert conv_a != conv_b
    assert conv_row(db, conv_a)["query_replied"] == 0
    assert conv_row(db, conv_b)["query_replied"] == 0
    assert conv_row(db, conv_a)["last_type"] == "query"
    assert conv_row(db, conv_b)["last_type"] == "query"
