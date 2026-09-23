#!/usr/bin/env python3
"""牧笛服务器 · Flute Post Server — REST API + WebSocket + Web UI  v3.0

Usage:
    python server.py              # default: 0.0.0.0:8765 (HTTP), 8766 (WS)
    python server.py --port 9000  # custom port

v3.1: A2A v4.3 — 消息类型 `deliver`（交付结果）取代 `done`；`done` 保留为
      deprecated 兼容别名，两者在状态机中视为同一类型（不因改名改变语义）。
v4.4: 归属校验 Ownership Gate（设计 §L1「通信 ≠ 调度」）—— 点对点消息只能送给
      本条会话的对端；不属于在办任务的一律拒绝 + 审计、不投递不回话。
      开关 FLUTE_OWNERSHIP_GATE=enforce|observe|off。
v3.0: WebSocket replaces SSE — single WS transport for all agent messages.
v2.3: A2A session control — message type field (chat/task/query/done/deliver) + 6-round limit.
v2.2: Message storm fix (self-filter + replayed marking), channel removal, sender-based bridge API.
v2.1: Dynamic join, token generation, message ACK, delivery tracking, pending replay.
v2.0: Agent directory, token auth, point-to-point messaging.
"""

import json
import os
import queue
import re
import secrets
import threading
import time
import asyncio
import argparse
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn

try:
    import websockets
    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    """HTTPServer with per-request threading (needed for concurrent SSE)."""
    daemon_threads = True

from urllib.parse import urlparse, parse_qs
from db import (
    get_connection, init_db, DB_PATH,
    get_adapter_state, list_adapter_states, begin_adapter_connection,
    record_adapter_negotiation, record_undeliverable,
    record_ownership_rejection, list_ownership_audit,
    record_convergence_audit, list_convergence_audit,
    lookup_idempotency, record_idempotency, idempotency_digest,
    mark_conversation_closed,
)

# ── 协议真源（v4.4）─────────────────────────────────────────────
# spec/protocol.yaml 是消息类型集 / 字段与必填 / 状态机转移 / 端点与传输的
# 唯一真源。server.py 不再自带第二份类型表：类型集、状态机、拒绝文案、
# 反馈上限全部从这里取（一处改，四处同步）。
import protocol_spec
from protocol_spec import (
    HELLO_ACK_EVENT, PROTOCOL_STATUS_EVENT, STATUS_UNNEGOTIATED,
    normalize_hello_ack,
)

try:
    SPEC = protocol_spec.get_spec()
except Exception as _spec_err:  # pragma: no cover - 缺真源即无法启动
    raise SystemExit(
        f"[flute] 无法加载协议真源 {protocol_spec.SPEC_PATH}: {_spec_err}\n"
        "       spec/protocol.yaml 是必需文件（协议唯一真源）。"
    )

# ── Delayed send queue (single worker thread) ─────────
# Items: (send_at_ts, target_type, target_id, message_json_str, dedup_key)
_delayed_queue: queue.Queue = queue.Queue()
# Delay window (seconds): jitter absorption + self-echo suppression.
# Overridable via FLUTE_DELAY_SECONDS (e.g. 0 for deterministic tests — this is
# also the window used by _check_echo, so 0 disables content-level echo dedup).
_DELAY_SECONDS = float(os.environ.get("FLUTE_DELAY_SECONDS", "12"))
# Echo dedup: (sender, content_prefix) → last seen timestamp
_dedup_window: dict[tuple[str, str], float] = {}
_dedup_lock = threading.Lock()

ADMIN_TOKEN = None  # set on startup


def _delayed_worker() -> None:
    """Background thread: drain _delayed_queue, dedup echos, push after delay."""
    global _dedup_window
    while True:
        item = _delayed_queue.get()
        if item is None:  # shutdown sentinel
            break
        send_at, target_type, target_id, msg_json, dedup_key = item

        # Echo dedup: skip if same (sender, content) seen in last 6s
        now = time.time()
        if dedup_key:
            with _dedup_lock:
                last = _dedup_window.get(dedup_key, 0)
                if now - last < _DELAY_SECONDS:
                    continue  # duplicate echo, skip
                _dedup_window[dedup_key] = now
            # Clean old entries periodically
            if len(_dedup_window) > 500:
                cutoff = now - _DELAY_SECONDS * 2
                _dedup_window = {k: v for k, v in _dedup_window.items() if v > cutoff}

        if send_at > now:
            time.sleep(send_at - now)

        # v3.0: Push to WebSocket connections
        if target_type == "agent":
            import sys
            try:
                msg = json.loads(msg_json)
                sys.stderr.write(f"[flute-dbg] delayed_worker: pushing to {target_id} msg_id={msg.get('id')}\n")
                sys.stderr.flush()
            except Exception:
                pass
        _ws_notify_agent(target_id, msg_json)


_worker_thread = threading.Thread(target=_delayed_worker, daemon=False, name="flute-delay")
_worker_thread.start()


def _shutdown_delayed_worker() -> None:
    """Signal the delayed worker to stop."""
    _delayed_queue.put(None)
    _worker_thread.join(timeout=10)


def _generate_token(prefix: str = "flute_") -> str:
    """Generate a random flute token."""
    return prefix + secrets.token_hex(16)


def verify_agent_token(token: str) -> dict | None:
    """Verify a flute_token and return agent info dict, or None.
    Checks both flute_agents (direct registration) and flute_tokens (dynamic join)."""
    conn = get_connection()
    # First check flute_agents
    row = conn.execute(
        "SELECT agent_id, display_name, framework FROM flute_agents WHERE flute_token = ?",
        (token,)
    ).fetchone()
    if row:
        conn.close()
        return dict(row)
    # Then check flute_tokens (dynamic join tokens)
    row = conn.execute(
        "SELECT agent_id, display_name FROM flute_tokens WHERE token = ?",
        (token,)
    ).fetchone()
    conn.close()
    if row:
        return dict(row)
    return None


def get_agent_channels(agent_id: str) -> list[str]:
    """Get all channel IDs an agent is a member of."""
    conn = get_connection()
    rows = conn.execute(
        "SELECT channel_id FROM flute_members WHERE agent_id = ?",
        (agent_id,)
    ).fetchall()
    conn.close()
    return [r["channel_id"] for r in rows]


def _check_echo(sender: str, content: str) -> bool:
    """Check if a message is an echo (same sender + content prefix within delay window).
    Returns True if echo (should be dropped), False if new (should be stored).
    Side effect: updates _dedup_window on non-echo."""
    global _dedup_window
    if not sender or not content:
        return False
    dedup_key = (sender, content[:80])
    now = time.time()
    with _dedup_lock:
        last = _dedup_window.get(dedup_key, 0)
        if now - last < _DELAY_SECONDS:
            return True  # echo
        _dedup_window[dedup_key] = now
    # Clean old entries periodically
    if len(_dedup_window) > 500:
        cutoff = now - _DELAY_SECONDS * 2
        _dedup_window = {k: v for k, v in _dedup_window.items() if v > cutoff}
    return False


def _normalize_content(content: str) -> str:
    """Normalize message content for duplicate-request detection.

    Design §5.2 (risk A2): trim, lowercase, collapse consecutive whitespace.
    """
    return re.sub(r"\s+", " ", (content or "").strip()).lower()


def _find_open_duplicate_request(conn, sender: str, channel_id: str, content: str) -> str | None:
    """Return the ``conversation_id`` of an *unclosed* ``request`` conversation
    that this sender already opened toward the same peer with the same content.

    Guard for design §5.2 risk A2 — 「同一对 A2A 之间，若存在未闭合的 request
    会话，则拒绝内容相同的新 request」.  There is **no time window**: as long as
    the earlier request has not been closed by ``deliver`` (or its deprecated
    alias ``done``, or ``answer``), a
    re-send of the same normalized content is refused — this catches semantic
    "nagging" that the 12s ``_check_echo`` window cannot.

    ``channel_id`` carries the peer identity: for point-to-point it is the
    deterministic ``dm:{a}:{b}`` key, which uniquely identifies the
    ``(sender, receiver)`` pair.  Returns ``None`` when no duplicate exists.
    """
    norm = _normalize_content(content)
    if not norm:
        return None
    # 会话「已闭合」的类型列表由真源生成（不再手写闭合类型清单）——
    # 升级改类型时这里自动跟随，见 protocol_spec.ProtocolSpec.closing_types()。
    closing = tuple(SPEC.closing_types())
    marks = ", ".join("?" for _ in closing)
    rows = conn.execute(
        "SELECT c.conversation_id, m.content FROM flute_conversations c "
        "JOIN flute_messages m ON m.conversation_id = c.conversation_id "
        "AND m.msg_type = 'request' "
        "WHERE c.msg_type = 'request' AND c.initiator = ? AND c.channel_id = ? "
        f"AND COALESCE(c.last_type, '') NOT IN ({marks})",
        (sender, channel_id, *closing)
    ).fetchall()
    for r in rows:
        if _normalize_content(r["content"]) == norm:
            return r["conversation_id"]
    return None


def _generate_conv_id(sender: str) -> str:
    """Generate a unique conversation_id: conv-{short}-{ts_ms}-{rand}."""
    short = sender.split(":")[-1][:2] if ":" in sender else sender[:2]
    ts = int(time.time() * 1000)
    rand = secrets.token_hex(3)
    return f"conv-{short}-{ts}-{rand}"


# A2A v4.1: feedback hard limit (replaces v3.0 task 6-round limit).
# v4.4: 取值来自协议真源（spec/protocol.yaml · state_machine.feedback_limit）
MAX_FEEDBACK = SPEC.feedback_limit

# ── A2A v4.3: `deliver` (交付结果) ──────────────────────────────
# The message type was historically called `done`, which collided with the
# *object state* `done` used by kanban tasks / Stories.  The type is
# now `deliver`; `done` remains a **deprecated alias** for the transition
# period.  Both names denote ONE message class in every state-machine
# judgement (transitions, closure detection, duplicate-request guard) — the
# rename changes terminology, never semantics.
# Rationale + migration rules: docs/protocol.md §6.1.1.
#
# Deliberately NOT canonicalised on write: a message sent as `done` is stored
# and echoed back as `done`.  Rewriting the value server-side would break
# existing consumers (and their tests) that still match on `done`.
# v4.4: 主名 / 别名 / 转移表全部由 spec/protocol.yaml 派生。
DELIVER = "deliver"
DELIVER_ALIASES = tuple(
    [DELIVER] + [a for a, canonical in SPEC.alias_map.items() if canonical == DELIVER]
)  # primary first; `done` = deprecated


def _check_conversation_limit(conv_id: str, msg_type: str, sender: str,
                                channel_id: str, conn=None,
                                content: str = "") -> tuple[bool, str]:
    """A2A v4.1/v4.2/v4.3 state machine — single authority in Flute service.

    Validates msg_type against the current conversation state, keyed by
    ``conversation_id``. Rejects illegal transitions with a descriptive
    error so the sending LLM can re-select a valid type.

    Types:
      task     → opens a conversation (requires no prior state)
      request  → opens a conversation: asks the peer to schedule it (§6.1)
      feedback → ask a question (limit: feedback_count < MAX_FEEDBACK)
      reply    → answer a feedback (prev must be feedback)
      deliver  → deliver the outcome + close (prev must be task/request/feedback/reply)
                 `done` is a deprecated alias — same class, same transitions
      query    → stateless one-shot ask (no story_id; prev must be empty/query)
      answer   → reply to a query (prev must be query), then close
      chat     → bypasses the state machine entirely (handled by caller)

    ``content`` is only needed for the duplicate-request guard (§6.4): a new
    ``request`` whose content duplicates an unclosed request with the same
    peer is refused.

    Returns (allowed, error_reason).
    """
    own_conn = False
    if conn is None:
        conn = get_connection()
        own_conn = True

    # chat bypasses state machine — but is not tracked here (caller filters).
    # v4.4: 绕过类型由真源判定（state_machine.bypass）。
    if SPEC.is_bypass(msg_type):
        if own_conn:
            conn.close()
        return (True, "")

    row = conn.execute(
        "SELECT msg_type, round_count, query_replied, feedback_count, last_type, initiator "
        "FROM flute_conversations WHERE conversation_id = ?", (conv_id,)
    ).fetchone()

    if not row:
        # New conversation — task (story mainline), query (stateless ask) or
        # request (ask the peer to schedule it) may open it.
        # v4.4: 可开启会话的类型来自协议真源（spec/protocol.yaml · state_machine.openers）
        if msg_type not in SPEC.openers:
            if own_conn:
                conn.close()
            return (False, SPEC.opener_rejection())

        # §6.4 duplicate-request guard: same peer + unclosed request + same
        # content → refuse.  No time window (semantic duplicate, not echo).
        if msg_type == "request":
            open_conv = _find_open_duplicate_request(conn, sender, channel_id, content)
            if open_conv:
                if own_conn:
                    conn.close()
                return (False,
                        f"你向该智能体提出的相同需求仍在处理中（会话 {open_conv} 未闭合）。"
                        "请等待其交付，或提出不同的补充信息。")
        conn.execute(
            "INSERT INTO flute_conversations "
            "(conversation_id, channel_id, msg_type, initiator, round_count, query_replied, feedback_count, last_type) "
            "VALUES (?, ?, ?, ?, 1, 0, 0, ?)",
            (conv_id, channel_id, msg_type, sender, msg_type)
        )
        conn.commit()
        if own_conn:
            conn.close()
        return (True, "")

    last_type = row["last_type"] or row["msg_type"]
    feedback_count = row["feedback_count"] or 0

    # ── State machine transition table（真源：spec/protocol.yaml）──
    # A2A v4.3: `deliver` with `done` as a deprecated alias — the two names are
    # ONE class here, so every row accepts both (交术语改名不改语义).
    # v4.4: 表本身与拒绝文案都取自协议真源；未知状态仍保守按「已关闭」处理。
    if SPEC.state_known(last_type):
        allowed = SPEC.is_allowed(last_type, msg_type)
        reason = SPEC.rejection_for(last_type)
    else:
        # Unknown/legacy state — treat as closed to be safe.
        allowed = False
        reason = SPEC.rejection_for("unknown")

    # feedback hard limit (v4.1: replaces task 6-round limit)
    if allowed and msg_type == "feedback" and feedback_count >= MAX_FEEDBACK:
        allowed = False
        reason = SPEC.feedback_limit_rejection()

    if not allowed:
        if own_conn:
            conn.close()
        return (False, reason)

    # Advance state
    # NOTE: the sent value is stored verbatim — `done` stays `done`,
    # `deliver` stays `deliver`.  Canonicalising here would silently rewrite
    # an existing consumer's message type; the alias only needs to be
    # *understood*, not propagated.
    new_feedback = feedback_count + 1 if msg_type == "feedback" else feedback_count
    new_round = (row["round_count"] or 0) + 1
    conn.execute(
        "UPDATE flute_conversations SET round_count = ?, feedback_count = ?, "
        "last_type = ?, updated_at = datetime('now','localtime') "
        "WHERE conversation_id = ?",
        (new_round, new_feedback, msg_type, conv_id)
    )
    # query → answer 关闭标记（query_replied 复用为「已回复」标记）
    if msg_type == "answer":
        conn.execute(
            "UPDATE flute_conversations SET query_replied = 1 WHERE conversation_id = ?",
            (conv_id,)
        )
    conn.commit()
    if own_conn:
        conn.close()
    return (True, "")


def _enqueue_delayed(agent_id: str, message: dict):
    """Enqueue a delayed push to an agent's WebSocket connection.

    NOTE: dedup_key is intentionally None — DM messages already pass
    _check_echo at intake (_send_message_to). Passing a dedup_key
    would cause the delayed_worker to skip the message as a self-duplicate
    (intake writes dedup_window at T=0, worker reads it back at T≈0.001,
    finds it's within 12s window, and skips via 'continue')."""
    _delayed_queue.put((
        time.time() + _DELAY_SECONDS,
        "agent",
        agent_id,
        json.dumps(message, ensure_ascii=False),
        None,  # dedup_key — intentionally None (see note above)
    ))


def _notify_channel(channel_id: str, message: dict):
    """Push message to all agents in a channel via delayed queue.

    For DM channels (dm: prefix), resolves the recipient from the
    structured channel_id and pushes directly to the target agent.
    """
    if channel_id.startswith("dm:"):
        parts = channel_id.split(":")
        if len(parts) >= 5:
            agent_a = f"{parts[1]}:{parts[2]}"
            agent_b = f"{parts[3]}:{parts[4]}"
            sender = message.get("sender", "")
            recipient_id = agent_b if sender == agent_a else agent_a
            _enqueue_delayed(recipient_id, message)
        return

    # Channel broadcast: get all members, push to each (excluding sender)
    conn = get_connection()
    rows = conn.execute(
        "SELECT agent_id FROM flute_members WHERE channel_id = ?",
        (channel_id,)
    ).fetchall()
    conn.close()
    sender = message.get("sender", "")
    for row in rows:
        agent_id = row["agent_id"]
        if agent_id == sender:
            continue
        _enqueue_delayed(agent_id, message)


def _recipients_for_channel(channel_id: str, sender: str) -> list:
    """该频道/私聊的接收方 agent_id 列表（不含发送方）。"""
    if channel_id.startswith("dm:"):
        parts = channel_id.split(":")
        if len(parts) >= 5:
            agent_a = f"{parts[1]}:{parts[2]}"
            agent_b = f"{parts[3]}:{parts[4]}"
            return [agent_b if sender == agent_a else agent_a]
        return []
    conn = get_connection()
    rows = conn.execute(
        "SELECT agent_id FROM flute_members WHERE channel_id = ?", (channel_id,)
    ).fetchall()
    conn.close()
    return [r["agent_id"] for r in rows if r["agent_id"] != sender]


# ═══════════════════════════════════════════════════════════════
#  v4.4 归属校验 · Ownership Gate（设计 §L1「通信 ≠ 调度」）
#  ─────────────────────────────────────────────────────────────
#  第一性结论（设计 §五）：**能回话 ≠ 能派任务**；**回应不构成授权**。
#  落地成一条可执行的入口规则 ——
#    点对点消息**只能送给「本条会话的对端」**（即派发者）。
#  两个视角看的是同一条规则：
#    · 发送方视角：**只能回给派发者** —— 不得向第三方发起
#    · 收信方视角：**不属于我在办的那一条任务** —— 不属于就收不到
#  拒绝发生在**投递之前**：消息不落库、不进延迟队列 ⇒ 接收方根本收不到
#  ⇒ **不处理、不回话**（不依赖接收方的自觉，是结构性的）。
#
#  开关：`FLUTE_OWNERSHIP_GATE` = `enforce`（默认）| `observe`（只记账不拦）| `off`（整层摘除）
# ═══════════════════════════════════════════════════════════════

OWNERSHIP_OK = "ok"
OWNERSHIP_MISSING = "missing_ownership"
OWNERSHIP_UNKNOWN_CONVERSATION = "unknown_conversation"
OWNERSHIP_SENDER_NOT_PARTICIPANT = "sender_not_participant"
OWNERSHIP_NOT_MY_TASK = "not_my_task"
OWNERSHIP_DISPATCHER_MISMATCH = "dispatcher_mismatch"
OWNERSHIP_PARENT_NOT_MINE = "parent_not_mine"

#: 原因码全集（审计面 / 运维可见面共用；顺序即文档顺序）
OWNERSHIP_REASON_CODES = [
    OWNERSHIP_MISSING,
    OWNERSHIP_UNKNOWN_CONVERSATION,
    OWNERSHIP_SENDER_NOT_PARTICIPANT,
    OWNERSHIP_NOT_MY_TASK,
    OWNERSHIP_DISPATCHER_MISMATCH,
    OWNERSHIP_PARENT_NOT_MINE,
]

#: 拒绝文案 —— 写给**发送方模型**看的话（不是错误码），与状态机拒绝对齐
OWNERSHIP_REASONS = {
    OWNERSHIP_MISSING:
        "本条消息没有归属信息：既不是开启新会话的类型(task/request/query)，"
        "也没有携带 conversation_id，无法判断它属于哪一条任务，拒绝进入流程。"
        "开启协作请用 task，提出需求请用 request，一次性咨询请用 query。",
    OWNERSHIP_UNKNOWN_CONVERSATION:
        "本条消息引用的会话不存在（conversation_id 未知），无法确认归属，拒绝进入流程。",
    OWNERSHIP_SENDER_NOT_PARTICIPANT:
        "你不是这条会话的参与方，无权在这条会话里发言 —— 归属校验拒绝。",
    OWNERSHIP_NOT_MY_TASK:
        "本条消息不属于收信方正在办的那一条任务：会话 {conv} 的对端不是 {recipient}。"
        "只能回给派发者（该会话的对端）；要拉动别人，请由本条会话的调度者开新会话。",
    OWNERSHIP_DISPATCHER_MISMATCH:
        "dispatcher 与会话的实际发起者不一致：本条会话由 {initiator} 发起，拒绝冒名派发。",
    OWNERSHIP_PARENT_NOT_MINE:
        "归属链断开：parent_task_id={parent} 不存在，或不是派给本条发送方的任务。"
        "只能推进派发给你的那一条。",
}


def ownership_gate_mode() -> str:
    """归属校验开关（**可开关 / 可摘除**）。

    - `enforce`（默认）：拒绝 + 审计
    - `observe`：只审计不拦（灰度观察期）
    - `off`：整层摘除，回落既有行为
    """
    raw = (os.environ.get("FLUTE_OWNERSHIP_GATE") or "").strip().lower()
    if raw in ("0", "off", "false", "no", "disabled"):
        return "off"
    if raw in ("observe", "audit", "warn", "dry-run", "dryrun"):
        return "observe"
    return "enforce"


def _dm_participants(channel_id: str) -> list:
    """从 dm 频道键解出两方 agent_id：``dm:{fw}:{id}:{fw}:{id}``。"""
    if not channel_id or not channel_id.startswith("dm:"):
        return []
    parts = channel_id.split(":")
    if len(parts) < 5:
        return []
    return [f"{parts[1]}:{parts[2]}", f"{parts[3]}:{parts[4]}"]


def validate_ownership(conn, *, sender: str, recipient: str, msg_type: str,
                       conversation_id: str, channel_id: str = "",
                       body: dict | None = None, recipient_label: str = ""):
    """归属校验（设计 §L1）。返回 ``(allowed, code, reason)``。

    ``allowed=False`` = 「不属于收信方在办的任务 / 无归属信息」⇒ 拒绝 + 审计。
    唯一豁免是**绕行类型**（真源 ``state_machine.bypass``，即 `chat`）：它不是
    协作、不参与状态机、从来没有归属可言 —— 逐字不变地放行。

    判定顺序（先命中先返回）：
      ① 绕行类型 → 放行
      ② 非开启类型且无 conversation_id → ``missing_ownership``
      ③ 会话不存在且非开启类型 → ``unknown_conversation``
      ④ 发送方不是会话参与方 → ``sender_not_participant``
      ⑤ 接收方不是会话对端 → ``not_my_task``（同一规则的另一视角「只能回给派发者」）
      ⑥ dispatcher 与会话发起者不一致 → ``dispatcher_mismatch``
      ⑦ parent_task_id 不是派给本条发送方的 → ``parent_not_mine``
    """
    body = body or {}
    label = recipient_label or recipient

    # ① 绕行类型（chat）：归属校验不适用 —— 保持既有行为
    if SPEC.is_bypass(msg_type):
        return (True, OWNERSHIP_OK, "")

    # ② 无归属信息：协作类消息却没有会话可归属
    if not conversation_id:
        if msg_type in SPEC.openers:
            return (True, OWNERSHIP_OK, "")
        # 未知/旧类型：放行给状态机的兜底分支 —— **类型错误按类型错误报**
        if not SPEC.is_known_type(msg_type):
            return (True, OWNERSHIP_OK, "")
        return (False, OWNERSHIP_MISSING, OWNERSHIP_REASONS[OWNERSHIP_MISSING])

    row = conn.execute(
        "SELECT conversation_id, channel_id, initiator, last_type"
        " FROM flute_conversations WHERE conversation_id = ?",
        (conversation_id,),
    ).fetchone()
    if row is None:
        # 开启类型（或未知类型）：会话尚未落库，由状态机判定 —— 放行
        if msg_type in SPEC.openers or not SPEC.is_known_type(msg_type):
            return (True, OWNERSHIP_OK, "")
        return (False, OWNERSHIP_UNKNOWN_CONVERSATION,
                OWNERSHIP_REASONS[OWNERSHIP_UNKNOWN_CONVERSATION])

    # ③ 点对点会话：双方明确 ⇒ 归属可判定
    participants = _dm_participants(row["channel_id"] or channel_id)
    if participants:
        if sender not in participants:
            return (False, OWNERSHIP_SENDER_NOT_PARTICIPANT,
                    OWNERSHIP_REASONS[OWNERSHIP_SENDER_NOT_PARTICIPANT])
        peers = [p for p in participants if p != sender]
        if peers and recipient != peers[0]:
            # 发送方视角的「只能回给派发者」与收信方视角的「不属于我在办的任务」
            # 是同一条规则的两面 —— 一次判定同时覆盖两条验收项。
            return (False, OWNERSHIP_NOT_MY_TASK,
                    OWNERSHIP_REASONS[OWNERSHIP_NOT_MY_TASK].format(
                        conv=conversation_id, recipient=label))

    # ④ 派发者自洽：显式给出时必须等于会话发起者（不得冒名派发）
    dispatcher = str(body.get("dispatcher") or "").strip()
    if dispatcher and dispatcher != (row["initiator"] or ""):
        return (False, OWNERSHIP_DISPATCHER_MISMATCH,
                OWNERSHIP_REASONS[OWNERSHIP_DISPATCHER_MISMATCH].format(
                    initiator=row["initiator"] or "?"))

    # ⑤ 归属链：parent_task_id 指向的那条消息必须是「派给本条发送方」的
    parent_id = str(body.get("parent_task_id") or "").strip()
    if parent_id:
        pm = conn.execute(
            "SELECT sender, to_name FROM flute_messages WHERE id = ?", (parent_id,)
        ).fetchone()
        owner_id = ""
        if pm is not None:
            owner = conn.execute(
                "SELECT agent_id FROM flute_agents WHERE agent_id = ? OR display_name = ?",
                (pm["to_name"] or "", pm["to_name"] or ""),
            ).fetchone()
            owner_id = owner["agent_id"] if owner else (pm["to_name"] or "")
        if pm is None or (owner_id and owner_id != sender):
            return (False, OWNERSHIP_PARENT_NOT_MINE,
                    OWNERSHIP_REASONS[OWNERSHIP_PARENT_NOT_MINE].format(parent=parent_id))

    return (True, OWNERSHIP_OK, "")


# ═══════════════════════════════════════════════════════════════
#  v4.5 会话收敛 · Session Convergence（设计 §L3）
#  ─────────────────────────────────────────────────────────────
#  第一性结论（设计 §L3）：生命周期 `发起 → 执行 → 交付 → 关闭`。
#    ① **终态收敛**：`deliver` / `answer` 是终态 ⇒ **对方不得再回**
#       （含绕行类型 `chat` —— 关闭之后**任何**类型都不得再推进这条会话）
#    ② **幂等**：同 `msg_id` 不重复处理
#       （不重复落库 / 不重复投递 / 不重复推进状态）
#    ③ **类型对齐**：不认识类型 ⇒ **直接失败 + 列出合法类型**
#       （不给「被拒再改道」留口子 —— 改道重发 = 纯浪费一轮）
#
#  终态类型集**不在代码里手写**：取自真源 `message_types[].closes_conversation`
#  （`SPEC.terminal_types()`）；合法类型集取自真源类型表。
#
#  三道光门都是**加法**，各自可单独关掉、回落既有行为：
#    FLUTE_TERMINAL_GATE = enforce（默认）| observe（只审计不拦）| off
#    FLUTE_IDEMPOTENCY   = enforce（默认，仅在发送方给了 msg_id 时生效）| off
#    FLUTE_TYPE_ALIGN    = enforce（默认）| observe（只审计不拦）| off
#
#  ⚠️ **拒绝码纪律（卡片约束：既有对外行为逐字不变）**：
#    既有拒绝信封的键（`error` / `reason` / `conversation_id`）**一律原样不动** ——
#    本层不新增拒绝码进 `error`。精确原因走**加法字段** `code`
#    （取值域 `convergence_code`：`conversation_limit` | `terminal_conversation` |
#     `unknown_type` | `duplicate_message`）。
#    唯一一处**新增拒绝**是「绕行类型穿过终态」（`chat` 在关闭后的会话上）：
#    既有状态机旁路不拦，本层拦（`FLUTE_TERMINAL_GATE=off` 即回落 201 旧行为）。
# ═══════════════════════════════════════════════════════════════

CONVERGENCE_TERMINAL = "terminal_conversation"
CONVERGENCE_UNKNOWN_TYPE = "unknown_type"
CONVERGENCE_DUPLICATE = "duplicate_message"
CONVERGENCE_LIMIT = "conversation_limit"   # 既有拒绝码原样（加法：`code` 里也认它）

#: 原因码全集（审计面 / 运维可见面共用）—— **真源一份**，代码里不摆第二份字面量。
#: 真源：`spec/protocol.yaml · convergence.reason_codes`；缺失（老真源）时兜底。
CONVERGENCE_REASON_CODES = SPEC.convergence_reason_codes() or [
    CONVERGENCE_LIMIT,
    CONVERGENCE_TERMINAL,
    CONVERGENCE_UNKNOWN_TYPE,
    CONVERGENCE_DUPLICATE,
]


def _tri_mode(env_name: str, default: str = "enforce") -> str:
    """三态开关解析：`enforce` / `observe` / `off`（别名见下）。"""
    raw = (os.environ.get(env_name) or "").strip().lower()
    if raw in ("0", "off", "false", "no", "disabled"):
        return "off"
    if raw in ("observe", "audit", "warn", "dry-run", "dryrun"):
        return "observe"
    if raw in ("enforce", "on", "true", "yes", "1"):
        return "enforce"
    return default


def terminal_gate_mode() -> str:
    """终态收敛开关（**可开关 / 可摘除**）。"""
    return _tri_mode("FLUTE_TERMINAL_GATE")


def type_align_mode() -> str:
    """类型对齐开关（**可开关 / 可摘除**）。"""
    return _tri_mode("FLUTE_TYPE_ALIGN")


def idempotency_mode() -> str:
    """幂等开关（**可开关 / 可摘除**）。"""
    return _tri_mode("FLUTE_IDEMPOTENCY")


def conversation_state(conn, conversation_id: str):
    """读一条会话的当前状态；不存在返回 None。"""
    if not conversation_id:
        return None
    return conn.execute(
        "SELECT conversation_id, channel_id, initiator, msg_type, round_count,"
        " feedback_count, last_type, COALESCE(closed_at, '') AS closed_at,"
        " COALESCE(closed_type, '') AS closed_type"
        " FROM flute_conversations WHERE conversation_id = ?",
        (conversation_id,),
    ).fetchone()


def conversation_receipt(row, *, msg_type: str = "", conversation_id: str = "") -> dict:
    """会话回执 —— 让发送方**一次就选对类型**，不必试探。

    「被拒 / 改道 / 重发」的浪费，根子是发送方看不到会话状态、只能猜。
    回执把状态机**摊开给发送方看**：当前状态、下一步允许什么、是否已关闭。

    ``row`` = 推进之后的会话行（None 表示这条消息**正在开启**新会话）。
    """
    if row is None:
        last_type = msg_type
        closed = bool(SPEC.is_terminal_type(msg_type))
        feedback_count = 0
        conv_id = conversation_id
        closed_type = msg_type if closed else ""
    else:
        last_type = row["last_type"] or row["msg_type"]
        closed = bool(row["closed_at"] or "") or SPEC.is_terminal_type(last_type)
        closed_type = (row["closed_type"] or "") or (last_type if closed else "")
        feedback_count = int(row["feedback_count"] or 0)
        conv_id = row["conversation_id"]
    return {
        "conversation_id": conv_id,
        "last_type": last_type,
        "allowed_types": [] if closed else SPEC.allowed_after(last_type),
        "closed": closed,
        "closed_type": closed_type,
        "feedback_remaining": max(0, MAX_FEEDBACK - feedback_count),
    }


def terminal_check(conn, *, msg_type: str, conversation_id: str) -> tuple:
    """终态收敛判定（设计 §L3 ①）。返回 ``(allowed, code, reason, receipt)``。

    **关闭之后任何类型都不得再推进这条会话** —— 包括绕行类型 `chat`。
    判定依据是**持久化的关闭痕**（`closed_at` / `closed_type`），不是
    「此刻的 last_type 恰好是终态」—— 关闭一旦成立就不再是普通状态。
    """
    if not conversation_id:
        return (True, "", "", None)
    row = conversation_state(conn, conversation_id)
    if row is None:
        return (True, "", "", None)
    closed_type = (row["closed_type"] or "") or (
        row["last_type"] if SPEC.is_terminal_type(row["last_type"]) else "")
    if not closed_type:
        return (True, "", "", None)
    return (False, CONVERGENCE_TERMINAL, SPEC.terminal_rejection(closed_type),
            conversation_receipt(row))


def type_alignment_check(msg_type: str) -> tuple:
    """类型对齐判定（设计 §L3 ③）。返回 ``(allowed, code, reason)``。

    不认识类型就**直接失败并列出合法类型**。既有行为是把未知类型放进状态机，
    报出「请用 feedback 或 deliver 回复」这种**指向错误类型的**话 —— 发送方
    照着改道重发，正是那 30–50% 浪费的来源。

    本层**不新增拒绝码**：既有状态机对未知类型本来就会拒（409
    `conversation_limit`），本层只在既有拒绝上补「精确原因码 + 合法类型集」。
    """
    if SPEC.is_known_type(msg_type):
        return (True, "", "")
    return (False, CONVERGENCE_UNKNOWN_TYPE, SPEC.unknown_type_rejection(msg_type))


def refusal_envelope(error: str, reason: str, *, conversation_id: str = "",
                     code: str = "", allowed_types=None, receipt=None,
                     audit_id: int = 0) -> dict:
    """拒绝信封 —— 既有键**原样不动**，新增的一律是加法键。

    既有拒绝（HEAD 起就在线上的形状）只有三个键：`error` / `reason` /
    `conversation_id`。本卡的三道门**不改这三个键的值**（卡片约束：既有对外
    行为逐字不变），新信息全部走加法键：

      · `code`          — 精确原因码（取值域见 `CONVERGENCE_REASON_CODES`）
      · `allowed_types` — 这条会话此刻的合法类型集（下一步一次选对，不必试探）
      · `conversation`  — 会话回执（状态摊开：`closed` / `last_type` …）
      · `audit_id`      — `flute_convergence_audit` 留痕行，便于事后追溯
    """
    payload: dict = {"error": error, "reason": reason, "conversation_id": conversation_id}
    if code:
        payload["code"] = code
    if allowed_types is not None:
        payload["allowed_types"] = list(allowed_types)
    if receipt is not None:
        payload["conversation"] = receipt
    if audit_id:
        payload["audit_id"] = audit_id
    return payload


def convergence_code(*, closed: bool = False, align_code: str = "",
                     align_mode: str = "off", term_mode: str = "off") -> str:
    """既有拒绝的**精确原因码**（加法字段，永不进 `error`）。

    优先级＝「最贴近根因的先答」：不认识类型（`unknown_type`）→ 会话已关闭
    （`terminal_conversation`）→ 普通状态不允许（`conversation_limit`，与既有
    `error` 同名，便于对账）。三道光门全 off ⇒ 返回 `""`（信封回到纯既有形状）。

    ⚠️ `closed` 必须是**既有状态机推进之前**的判定结果（见调用点的注释）。
    """
    if align_code and align_mode != "off":
        return align_code
    if term_mode != "off" and closed:
        return CONVERGENCE_TERMINAL
    if align_mode != "off" or term_mode != "off":
        return CONVERGENCE_LIMIT
    return ""


# ═══════════════════════════════════════════════════════════════
#  v4.4 协议协商 · 握手 / 差集回算 / 投递能力预检
#  真源：spec/protocol.yaml · 模型说明：docs/protocol-negotiation.md
# ═══════════════════════════════════════════════════════════════

def _negotiated_claims(conn, agent_id: str):
    """该 agent **本次连接**声明的类型集；未协商返回 None（→ 宽容旧行为）。"""
    state = get_adapter_state(agent_id, conn=conn)
    if state and state.get("claims_active"):
        return state.get("claimed_types") or [], state
    return None, state


def handle_hello_ack(agent_id: str, ack: dict) -> dict:
    """客户端握手 → 服务端回算差集与定级 → 落库 → 返回 protocol_status 负载。

    差集必须由服务端算：服务端是**唯一知道全集的地方**，也让客户端不必各自
    再写一份比对逻辑（复制知识）。
    """
    state = get_adapter_state(agent_id) or {}
    report = SPEC.evaluate_client(
        claimed_types=ack.get("claimed_types"),
        contract_fingerprint=ack.get("contract_fingerprint"),
        protocol_version=ack.get("protocol_version"),
        adapter_name=ack.get("adapter_name", ""),
        adapter_version=ack.get("adapter_version", ""),
        undeliverable=state.get("undeliverable") or {},
    )
    report["claims_declared"] = ack.get("claimed_types") is not None
    record_adapter_negotiation(
        agent_id,
        adapter_name=ack.get("adapter_name", ""),
        adapter_version=ack.get("adapter_version", ""),
        protocol_version=ack.get("protocol_version", ""),
        contract_fingerprint=ack.get("contract_fingerprint", ""),
        claimed_types=ack.get("claimed_types") or [],
        # 覆盖集由协议真源算（声明主名即覆盖别名）—— 账目收敛与差集回算同一套语义
        covers=SPEC.covered_types(ack.get("claimed_types") or []),
        status=report["status"],
        change_class=report["change_class"],
        missing_types=report["missing_types"],
        extra_types=report["extra_types"],
        responsibility=report["responsibility"],
        fix_hint=report["fix_hint"],
    )
    name = ack.get("adapter_name") or "unknown"
    ver = ack.get("adapter_version") or "unknown"
    report["diagnose_url"] = f"/api/v1/diagnose?adapter={name}&version={ver}"
    print(
        f"[flute] handshake: {agent_id} adapter={name} {ver} "
        f"status={report['status']} class={report['change_class']} "
        f"missing={report['missing_types']} extra={report['extra_types']}"
    )
    return report


def precheck_delivery_batch(conn, msg_type: str, recipients) -> dict:
    """投递能力预检（设计 v1.1 §五第 4 条：价值最高的一项）。

    对每个接收方用**它自己声明的 claimed_types** 校验：

    * 未协商 → 不知道能力 → 宽容（老客户端不得被拒）
    * 已声明且含该类型 → 正常
    * 已声明但不含 + 该类型为 strict → 不可投递（回报发送方「对方收不到」）
    * 已声明但不含 + 该类型为 legacy → 宽容投递，但记账

    返回 ``{"blocked": (agent_id, state) | None, "account": [agent_id], "refused": [agent_id]}``
    """
    blocked, account, refused = None, [], []
    for agent_id in recipients:
        claims, state = _negotiated_claims(conn, agent_id)
        decision = SPEC.precheck_delivery(msg_type, claims)
        if decision["decision"] == "refused_strict":
            refused.append(agent_id)
            if blocked is None:
                blocked = (agent_id, state or {})
        elif decision["account"]:
            account.append(agent_id)
    return {"blocked": blocked, "account": account, "refused": refused}


def undeliverable_payload(msg_type: str, recipient_label: str, agent_id: str, state: dict) -> dict:
    """「对方收不到」的回报体 —— 发送方不该傻等。"""
    adapter_name = (state or {}).get("adapter_name") or "unknown"
    adapter_version = (state or {}).get("adapter_version") or "unknown"
    missing = (state or {}).get("missing_types") or [msg_type]
    profile = SPEC.adapter_profile(adapter_name)
    min_version = profile.get("min_supported_version") or SPEC.version
    return {
        "error": "undeliverable_type",
        "reason": SPEC.undeliverable_reason(
            msg_type=msg_type, recipient=recipient_label,
            adapter_version=adapter_version, missing_types=missing,
        ),
        "recipient": recipient_label,
        "recipient_agent_id": agent_id,
        "msg_type": msg_type,
        "recipient_adapter_name": adapter_name,
        "recipient_adapter_version": adapter_version,
        "recipient_missing_types": missing,
        "fix_hint": (
            f"让对方把 {adapter_name} 适配器升级到 >= {min_version}，"
            f"或改走 CLI / MCP 兜底通道。差异清单见 "
            f"/api/v1/diagnose?adapter={adapter_name}&version={adapter_version}"
        ),
    }


class FluteHandler(BaseHTTPRequestHandler):
    """HTTP request handler for Flute Post API."""

    def log_message(self, format, *args):
        """Quiet logging — only errors."""
        if args[1] != "200":
            print(f"[flute] {self.client_address[0]} - {format % args}")

    def _send_json(self, data, status=200):
        """Send JSON response."""
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status, message):
        self._send_json({"error": message}, status)

    def _read_body(self) -> dict:
        """Read and parse JSON body."""
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw)

    def _parse_path(self):
        """Parse URL path into components."""
        parsed = urlparse(self.path)
        path_parts = [p for p in parsed.path.split("/") if p]
        qs = parse_qs(parsed.query)
        return path_parts, qs

    # ── CORS preflight ──
    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.end_headers()

    # ── GET dispatcher ──
    def do_GET(self):
        path_parts, qs = self._parse_path()

        # Root: serve index.html
        if self.path == "/" or self.path == "":
            return self._serve_static("index.html")

        # Static files
        if len(path_parts) == 1 and path_parts[0] != "api":
            return self._serve_static(path_parts[0])

        # API routes
        if len(path_parts) >= 1 and path_parts[0] == "api":
            return self._handle_api_get(path_parts[1:], qs)

        self._send_error(404, "Not found")

    def _serve_static(self, filename):
        """Serve a static file from static/ directory."""
        static_dir = os.path.join(os.path.dirname(__file__), "static")
        filepath = os.path.join(static_dir, filename)
        if not os.path.abspath(filepath).startswith(os.path.abspath(static_dir)):
            self._send_error(403, "Forbidden")
            return
        if not os.path.exists(filepath):
            self._send_error(404, "Not found")
            return

        content_type = "text/html"
        if filename.endswith(".css"):
            content_type = "text/css"
        elif filename.endswith(".js"):
            content_type = "application/javascript"
        elif filename.endswith(".json"):
            content_type = "application/json"

        with open(filepath, "rb") as f:
            data = f.read()

        self.send_response(200)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _handle_api_get(self, parts, qs):
        """Route API GET requests."""
        if not parts:
            return self._send_json({
                "name": "牧笛 · Flute Post",
                "version": "3.0.0",
                "db": DB_PATH,
                "endpoints": ["/api/v1/channels", "/api/v1/agents", "/ws (WebSocket)", "/api/v1/messages/to"],
            })

        if parts[0] == "v1":
            if len(parts) == 1:
                return self._send_json({
                    "name": "牧笛 · Flute Post",
                    "version": "3.0.0",
                    "db": DB_PATH,
                })
            return self._handle_v1_get(parts[1:], qs)

        self._send_error(404, "Unknown API version")

    def _handle_v1_get(self, parts, qs):
        """Route API v1 GET requests."""
        if not parts:
            return self._send_json({"version": "2.0.0"})

        # /api/v1/messages/:id/status  (v2.1: query delivery status)
        if parts[0] == "messages" and len(parts) == 3 and parts[2] == "status":
            return self._get_message_status(parts[1])

        # /api/v1/messages/sender/:agent_id  (v2.2: query messages by sender for bridge)
        if parts[0] == "messages" and len(parts) >= 3 and parts[1] == "sender":
            return self._get_messages_by_sender(parts[2], qs)

        # /api/v1/protocol  (v4.4: 协议真源 / 指纹 / MCP schema)
        if parts[0] == "protocol":
            return self._get_protocol()

        # /api/v1/diagnose?adapter=<name>&version=<v>  (v4.4: 差异清单 + 修复项)
        if parts[0] == "diagnose":
            return self._diagnose(qs)

        # /api/v1/ownership/audit?limit=&code=  (v4.4: 归属校验拒绝记录)
        if parts[0] == "ownership" and len(parts) >= 2 and parts[1] == "audit":
            return self._ownership_audit(qs)

        # /api/v1/convergence/audit?limit=&code=  (v4.5: 会话收敛审计)
        if parts[0] == "convergence" and len(parts) >= 2 and parts[1] == "audit":
            return self._convergence_audit(qs)

        # /api/v1/agents  or  /api/v1/agents?name=xxx
        if parts[0] == "agents":
            return self._list_agents(qs)

        # /api/v1/channels
        if parts[0] == "channels":
            if len(parts) == 1:
                return self._list_channels()
            if len(parts) == 3 and parts[2] == "messages":
                return self._get_messages(parts[1], qs)
            if len(parts) == 3 and parts[2] == "members":
                return self._list_members(parts[1])
            if len(parts) == 2:
                return self._get_channel(parts[1])

        # /api/v1/stories/:id/messages
        if parts[0] == "stories" and len(parts) == 3 and parts[2] == "messages":
            return self._get_story_messages(parts[1])

        self._send_error(404, "Unknown endpoint")

    # ── POST dispatcher ──
    def do_POST(self):
        path_parts, qs = self._parse_path()

        if len(path_parts) >= 2 and path_parts[0] == "api" and path_parts[1] == "v1":
            return self._handle_v1_post(path_parts[2:], qs)

        self._send_error(404, "Not found")

    def _handle_v1_post(self, parts, qs):
        body = self._read_body()

        # /api/v1/tokens/generate  (v2.1: generate token for dynamic join)
        if parts[0] == "tokens" and len(parts) >= 2 and parts[1] == "generate":
            return self._generate_agent_token(body)

        # /api/v1/agents  (register)
        if parts[0] == "agents" and len(parts) == 1:
            return self._register_agent(body)

        # /api/v1/messages/to  (point-to-point)
        if parts[0] == "messages" and len(parts) >= 2 and parts[1] == "to":
            return self._send_message_to(body)

        # /api/v1/messages/:id/ack  (v2.1: acknowledge delivery)
        if parts[0] == "messages" and len(parts) == 3 and parts[2] == "ack":
            return self._ack_message(parts[1], body)

        # /api/v1/channels
        if parts[0] == "channels":
            if len(parts) == 1:
                return self._create_channel(body)
            if len(parts) == 3 and parts[2] == "messages":
                return self._send_message(parts[1], body)
            if len(parts) == 3 and parts[2] == "members":
                return self._add_member(parts[1], body)

        # /api/v1/messages/:id/link-story
        if parts[0] == "messages" and len(parts) == 3 and parts[2] == "link-story":
            return self._link_story(parts[1], body)

        self._send_error(404, "Unknown endpoint")

    def do_DELETE(self):
        path_parts, qs = self._parse_path()

        if len(path_parts) >= 4 and path_parts[0] == "api" and path_parts[1] == "v1":
            # /api/v1/channels/:id/members/:agent
            if (len(path_parts) >= 5 and
                path_parts[2] == "channels" and
                path_parts[4] == "members"):
                return self._remove_member(path_parts[3], path_parts[5])

        self._send_error(404, "Not found")

    # ═══════════════════════════════════════════════════════
    #  /api/v1/agents
    # ═══════════════════════════════════════════════════════
    def _protocol_state_for(self, agent_id, adapter_states):
        """运维视角的协议状态（v4.4：一眼看出谁该升级）。"""
        state = adapter_states.get(agent_id)
        if not state:
            return {
                "status": STATUS_UNNEGOTIATED,
                "negotiated": False,
                "adapter_name": "",
                "adapter_version": "",
                "protocol_version": "",
                "contract_fingerprint": "",
                "change_class": "",
                "responsibility": "",
                "missing_types": [],
                "extra_types": [],
                "undeliverable": {},
                "undeliverable_total": 0,
                "fix_hint": "该客户端从未握手（未协商）：不清楚其适配器支持哪些类型。",
                "updated_at": None,
            }
        undeliverable = state.get("undeliverable") or {}
        status = state.get("status") or STATUS_UNNEGOTIATED
        fix_hint = state.get("fix_hint") or ""
        if not fix_hint and status == STATUS_UNNEGOTIATED:
            fix_hint = ("该客户端未协商（连接时未上报适配器能力）：无法判断它支持哪些类型，"
                        "服务端按旧行为宽容投递。让它升级适配器并在首帧回 hello_ack。")
        return {
            "status": status,
            "negotiated": bool(state.get("claims_active")),
            "adapter_name": state.get("adapter_name") or "",
            "adapter_version": state.get("adapter_version") or "",
            "protocol_version": state.get("protocol_version") or "",
            "contract_fingerprint": state.get("contract_fingerprint") or "",
            "change_class": state.get("change_class") or "",
            "responsibility": state.get("responsibility") or "",
            "missing_types": state.get("missing_types") or [],
            "extra_types": state.get("extra_types") or [],
            "claimed_types": state.get("claimed_types") or [],
            "undeliverable": undeliverable,
            "undeliverable_total": sum(int(v) for v in undeliverable.values()),
            "fix_hint": fix_hint,
            "updated_at": state.get("updated_at"),
        }

    def _list_agents(self, qs):
        """List registered agents. Optional ?name=xxx filter.

        v4.4：每条记录附 ``protocol`` —— 适配器版本与协议状态（协商结果 /
        缺失类型 / 未处理记账），运维界面据此看出谁该升级。
        """
        adapter_states = list_adapter_states()
        conn = get_connection()
        name_filter = qs.get("name", [None])[0]
        if name_filter:
            row = conn.execute(
                "SELECT agent_id, display_name, framework, created_at FROM flute_agents WHERE display_name = ?",
                (name_filter,)
            ).fetchone()
            if not row:
                conn.close()
                return self._send_error(404, f"Agent '{name_filter}' not found")
            d = dict(row)
            online = conn.execute(
                "SELECT 1 FROM flute_connections WHERE agent_id = ?", (d["agent_id"],)
            ).fetchone()
            conn.close()
            d["online"] = online is not None
            d["protocol"] = self._protocol_state_for(d["agent_id"], adapter_states)
            return self._send_json(d)

        rows = conn.execute(
            "SELECT agent_id, display_name, framework, created_at FROM flute_agents ORDER BY display_name"
        ).fetchall()
        online = {r["agent_id"] for r in conn.execute("SELECT agent_id FROM flute_connections").fetchall()}
        conn.close()
        result = []
        for r in rows:
            d = dict(r)
            d["online"] = d["agent_id"] in online
            d["protocol"] = self._protocol_state_for(d["agent_id"], adapter_states)
            result.append(d)
        return self._send_json(result)

    # ── v4.4: GET /api/v1/protocol ─────────────────────────
    def _get_protocol(self):
        """协议真源（与 WS 首帧 hello 同源）—— 供 MCP / CLI / 运维消费。"""
        payload = SPEC.hello_payload()
        payload["spec_path"] = os.path.relpath(SPEC.path, os.path.dirname(os.path.abspath(__file__)))
        payload["mcp_tool_schema"] = SPEC.mcp_tool_schema()
        payload["strict_types"] = [t["name"] for t in SPEC.message_types if t.get("tolerance") == "strict"]
        payload["breaking_types"] = SPEC.breaking_types()
        # 协商结论取值域（status 枚举 + 定级→状态映射）—— 适配器据此解释 protocol_status，
        # 不必自己再写一份状态清单（那又是「复制知识」）。
        payload["negotiation"] = SPEC.negotiation_payload()
        payload["agents_url"] = "/api/v1/agents"
        return self._send_json(payload)

    # ── v4.4: GET /api/v1/diagnose ─────────────────────────
    def _diagnose(self, qs):
        """按适配器名与版本给出：缺失类型 / conformance 用例 / 修复项。

        目的：**别让每只羊重复付一次定位成本**（设计 §5.5）。
        """
        adapter = (qs.get("adapter", [""])[0] or "").strip()
        version = (qs.get("version", [""])[0] or "").strip()
        if not adapter and not version:
            return self._send_error(400, "adapter 与 version 至少给一个，例如 /api/v1/diagnose?adapter=hermes&version=4.1.0")
        if version and not re.fullmatch(r"\d+(\.\d+)*", version):
            return self._send_error(400, f"version 需为 semver 形式（收到 {version!r}）")

        # 若该适配器当前已握手，用实测声明（比按版本猜更准）。
        # 但**只认版本一致的那条**：不同版本的另一只羊的声明不是本次询问对象的能力，
        # 否则 /diagnose 会答非所问（拿 4.3 的能力回答 4.1 的提问），且结果随
        # 「此刻谁在线」而变。
        claimed, state = None, None
        if adapter:
            for agent_id, st in list_adapter_states().items():
                if (st.get("adapter_name") or "") != adapter or not st.get("claims_active"):
                    continue
                if version and (st.get("adapter_version") or "") != version:
                    continue
                claimed, state = st.get("claimed_types") or [], st
                break
        if not version and state:
            version = state.get("adapter_version") or ""

        payload = SPEC.diagnose(
            adapter=adapter, version=version, claimed_types=claimed,
            contract_fingerprint=(state or {}).get("contract_fingerprint", ""),
        )
        payload["negotiated"] = claimed is not None
        payload["negotiated_agent_id"] = state.get("agent_id") if state else None
        payload["reported_adapter_version"] = (state or {}).get("adapter_version", "")
        oldest = min((str(e["since_version"]) for e in SPEC.change_log), key=protocol_spec.version_key, default=SPEC.version)
        payload["change_log_coverage_since"] = oldest
        if version and protocol_spec.version_key(version) < protocol_spec.version_key(oldest):
            payload["version_too_old"] = True
            payload["fix_options"].append({
                "kind": "handshake",
                "text": f"版本 {version} 早于变更日志覆盖范围（{oldest}）：建议直接升级适配器并让它在首帧上报 claimed_types，"
                        "由服务端回算精确差集。",
            })
        return self._send_json(payload)

    def _ownership_audit(self, qs):
        """GET /api/v1/ownership/audit?limit=&code=

        归属校验的**审计面**（设计 §L1：拒绝必须留痕、原因可查）。
        只读，不含正文（只有内容摘要），可以放心地被运维/复盘直接拉取。
        """
        limit_raw = (qs.get("limit", ["50"])[0] or "").strip()
        code = (qs.get("code", [""])[0] or "").strip()
        try:
            limit = int(limit_raw) if limit_raw else 50
        except ValueError:
            return self._send_error(400, f"limit 需为整数（收到 {limit_raw!r}）")
        if code and code not in OWNERSHIP_REASON_CODES:
            return self._send_error(
                400, f"未知原因码 {code!r}；合法取值：{', '.join(OWNERSHIP_REASON_CODES)}")
        conn = get_connection()
        try:
            items = list_ownership_audit(limit=limit, reason_code=code, conn=conn)
        finally:
            conn.close()
        return self._send_json({
            "mode": ownership_gate_mode(),
            "reason_codes": list(OWNERSHIP_REASON_CODES),
            "filter": {"limit": limit, "code": code},
            "count": len(items),
            "items": items,
        })

    def _convergence_audit(self, qs):
        """GET /api/v1/convergence/audit?limit=&code=

        会话收敛的**审计面**（设计 §L3：终态收敛 / 幂等 / 类型对齐都要留痕）。
        只读，不含正文（只有内容摘要），可以放心地被运维/复盘直接拉取。

        这也是验收的证据面：改造前后「被拒 / 改道 / 重发」的次数，
        直接按 `reason_code` 分组数就能对比。
        """
        limit_raw = (qs.get("limit", ["50"])[0] or "").strip()
        code = (qs.get("code", [""])[0] or "").strip()
        try:
            limit = int(limit_raw) if limit_raw else 50
        except ValueError:
            return self._send_error(400, f"limit 需为整数（收到 {limit_raw!r}）")
        if code and code not in CONVERGENCE_REASON_CODES:
            return self._send_error(
                400, f"未知原因码 {code!r}；合法取值：{', '.join(CONVERGENCE_REASON_CODES)}")
        conn = get_connection()
        try:
            items = list_convergence_audit(limit=limit, reason_code=code, conn=conn)
        finally:
            conn.close()
        return self._send_json({
            "modes": {
                "terminal_gate": terminal_gate_mode(),
                "type_align": type_align_mode(),
                "idempotency": idempotency_mode(),
            },
            "reason_codes": list(CONVERGENCE_REASON_CODES),
            "filter": {"limit": limit, "code": code},
            "count": len(items),
            "items": items,
        })

    def _register_agent(self, body):
        """Register a new agent. Requires admin token in header."""
        # Auth check
        auth_header = self.headers.get("Authorization", "")
        token = auth_header.replace("Bearer ", "").strip()
        if token != ADMIN_TOKEN:
            return self._send_error(403, "Admin token required. Use Authorization: Bearer <admin_token>")

        agent_id = body.get("agent_id", "").strip()
        display_name = body.get("display_name", "").strip()
        framework = body.get("framework", "").strip()

        if not agent_id or not display_name:
            return self._send_error(400, "agent_id and display_name are required")

        flute_token = _generate_token()

        conn = get_connection()
        try:
            conn.execute(
                "INSERT INTO flute_agents (agent_id, display_name, framework, flute_token) VALUES (?, ?, ?, ?)",
                (agent_id, display_name, framework, flute_token)
            )
            conn.commit()
        except Exception as e:
            conn.close()
            return self._send_error(409, f"Agent already exists or error: {e}")
        conn.close()

        print(f"[flute] Agent registered: {agent_id} ({display_name})")

        return self._send_json({
            "agent_id": agent_id,
            "display_name": display_name,
            "flute_token": flute_token,
            "framework": framework,
            "registered": True,
        }, 201)

    # ── v2.1: POST /api/v1/tokens/generate ─────────────────
    def _generate_agent_token(self, body):
        """Generate a flute token for dynamic agent join. Local-trusted."""
        # Auth check — skip for localhost (adapter auto-registration)
        auth_header = self.headers.get("Authorization", "")
        req_token = auth_header.replace("Bearer ", "").strip()
        is_local = self.client_address[0] in ("127.0.0.1", "::1", "localhost")
        if not is_local and req_token != ADMIN_TOKEN:
            return self._send_error(403, "Admin token required")

        display_name = body.get("display_name", "").strip()
        agent_id = body.get("agent_id", "").strip()

        if not display_name:
            return self._send_error(400, "display_name is required")

        # Auto-generate agent_id if not provided
        if not agent_id:
            agent_id = f"hermes:{display_name.lower().replace(' ', '-')}"

        flute_token = _generate_token()

        conn = get_connection()
        try:
            conn.execute(
                "INSERT INTO flute_tokens (token, agent_id, display_name) VALUES (?, ?, ?)",
                (flute_token, agent_id, display_name)
            )
            conn.commit()
        except Exception as e:
            conn.close()
            return self._send_error(409, f"Token already exists or error: {e}")
        conn.close()

        print(f"[flute] Token generated for: {agent_id} ({display_name})")

        return self._send_json({
            "flute_token": flute_token,
            "agent_id": agent_id,
            "display_name": display_name,
            "note": "Configure this token in your agent, then it auto-registers on first SSE connect.",
        }, 201)

    # ── v2.1: POST /api/v1/messages/:id/ack ────────────────
    def _ack_message(self, msg_id, body):
        """Receiver acknowledges message delivery. v2.4: token-auth for identity."""
        # Resolve agent identity from Authorization header
        auth_header = self.headers.get("Authorization", "")
        token = auth_header.replace("Bearer ", "").strip()
        if token:
            agent_info = verify_agent_token(token)
            agent_id = agent_info["agent_id"] if agent_info else "unknown"
        else:
            agent_id = body.get("agent_id", body.get("from", "unknown"))
        try:
            msg_id_int = int(msg_id)
        except ValueError:
            return self._send_error(400, "Invalid message ID")

        conn = get_connection()
        row = conn.execute("SELECT id, delivery_status FROM flute_messages WHERE id = ?", (msg_id_int,)).fetchone()
        if not row:
            conn.close()
            return self._send_error(404, "Message not found")

        conn.execute(
            "UPDATE flute_messages SET delivery_status = 'delivered' WHERE id = ?",
            (msg_id_int,)
        )
        conn.commit()
        conn.close()

        return self._send_json({
            "message_id": msg_id_int,
            "delivery_status": "delivered",
            "acked": True,
        })

    # ── v2.1: GET /api/v1/messages/:id/status ──────────────
    def _get_message_status(self, msg_id):
        """Query delivery status of a message."""
        try:
            msg_id_int = int(msg_id)
        except ValueError:
            return self._send_error(400, "Invalid message ID")

        conn = get_connection()
        row = conn.execute(
            "SELECT id, delivery_status, sender, content, created_at FROM flute_messages WHERE id = ?",
            (msg_id_int,)
        ).fetchone()
        conn.close()
        if not row:
            return self._send_error(404, "Message not found")

        return self._send_json(dict(row))

    # ── v2.2: GET /api/v1/messages/sender/:agent_id ────────
    def _get_messages_by_sender(self, agent_id, qs):
        """Query messages sent by a specific agent. Used by flute-bridge for per-agent sync."""
        since = qs.get("since", [None])[0]
        limit = int(qs.get("limit", [100])[0])

        conn = get_connection()
        if since:
            rows = conn.execute(
                "SELECT m.*, a.display_name as sender_name FROM flute_messages m "
                "LEFT JOIN flute_agents a ON a.agent_id = m.sender "
                "WHERE m.sender = ? AND m.id > ? "
                "ORDER BY m.id ASC LIMIT ?",
                (agent_id, int(since), limit)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT m.*, a.display_name as sender_name FROM flute_messages m "
                "LEFT JOIN flute_agents a ON a.agent_id = m.sender "
                "WHERE m.sender = ? "
                "ORDER BY m.id DESC LIMIT ?",
                (agent_id, limit)
            ).fetchall()
        conn.close()

        messages = [dict(r) for r in rows]
        if not since:
            messages.reverse()

        return self._send_json(messages)

    # ── /api/v1/messages/to ───────────────────────────────
    def _send_message_to(self, body):
        """Point-to-point message by display_name. v2.4: token-auth, server resolves sender."""
        # Parse sender identity from Authorization header (v2.4)
        auth_header = self.headers.get("Authorization", "")
        token = auth_header.replace("Bearer ", "").strip()
        if token:
            agent_info = verify_agent_token(token)
            sender = agent_info["agent_id"] if agent_info else "unknown"
        else:
            # Fallback: allow body-specified sender for backward compat
            sender = body.get("from", body.get("sender", "unknown"))

        to_name = body.get("to", "").strip()
        content = body.get("content", "").strip()
        # v2.3 (+ v4.3: `deliver`, with `done` kept as a deprecated alias):
        # accept `type`, fall back to msg_type.
        msg_type = body.get("type", body.get("msg_type", SPEC.default_message_type()))
        story_id = body.get("story_id", "")
        origin = body.get("origin", "")

        if not to_name or not content:
            return self._send_error(400, "to and content are required")

        # Look up recipient: try agent_id first, then display_name
        conn = get_connection()
        row = conn.execute(
            "SELECT agent_id, display_name FROM flute_agents WHERE agent_id = ? OR display_name = ?",
            (to_name, to_name)
        ).fetchone()
        if not row:
            conn.close()
            return self._send_error(404, f"Agent '{to_name}' not found. Use GET /api/v1/agents to see available agents.")

        target_agent_id = row["agent_id"]

        # Auto-register sender if not in directory
        existing_sender = conn.execute(
            "SELECT agent_id FROM flute_agents WHERE agent_id = ?", (sender,)
        ).fetchone()
        if not existing_sender:
            sender_token = _generate_token()
            sender_display = sender.split(":", 1)[-1] if ":" in sender else sender
            sender_framework = sender.split(":")[0] if ":" in sender else "unknown"
            conn.execute(
                "INSERT OR IGNORE INTO flute_agents (agent_id, display_name, framework, flute_token) VALUES (?, ?, ?, ?)",
                (sender, sender_display, sender_framework, sender_token),
            )
            print(f"[flute] Auto-registered sender: {sender} ({sender_display})")

        # 拒绝自发送（回音）
        if sender == target_agent_id:
            conn.close()
            return self._send_error(400, "不能给自己发消息 · Cannot send to self")

        # ── v4.5 幂等（设计 §L3 ②）──────────────────────────────
        # 同一发送方重复投递同一 `msg_id` ⇒ **只处理一次**：不重复落库、
        # 不重复投递、不重复推进状态；直接回带首投的收据（message_id 相同）。
        # 只在发送方**主动给了** msg_id 时生效 —— 没给就一切照旧（不回归）。
        idem_mode = idempotency_mode()
        msg_id_raw = str(body.get("msg_id") or "").strip()
        idem_key = (idempotency_digest(sender, msg_id_raw)
                    if (idem_mode != "off" and msg_id_raw) else "")
        if idem_key:
            prev = lookup_idempotency(idem_key, conn=conn)
            if prev:
                record_convergence_audit(
                    reason_code=CONVERGENCE_DUPLICATE,
                    reason="同一 msg_id 重复投递：只处理一次（未重复落库、未重复投递、未重复推进状态）",
                    mode=idem_mode, decision="deduplicated", msg_type=msg_type,
                    sender=sender, recipient=target_agent_id,
                    conversation_id=prev["conversation_id"] or "",
                    idem_digest=idem_key, content=content, conn=conn,
                )
                conn.close()
                return self._send_json({
                    "message_id": prev["message_id"],
                    "status": "duplicate",
                    "duplicate": True,
                    "recipient": to_name,
                    "conversation_id": prev["conversation_id"] or "",
                    "dm": True,
                    "reason": "同一 msg_id 重复投递：只处理一次（返回首投的消息 id）",
                }, 200)

        # ── v4.5 类型对齐（设计 §L3 ③）──────────────────────────
        # 「不静默改道」＝ 服务端**不替发送方猜类型**，也不在拒绝里把话说成
        # 「请你改用 X」（那正是「被拒 → 改道 → 重发」的诱因）。
        # 未知类型既有状态机本来就会拒 ⇒ 本层**不另造拒绝码**（既有 `error` 逐字
        # 不变），只在既有拒绝上加两个加法键：`code` = 精确原因码（真源取值域）、
        # `allowed_types` = 合法类型集。唯一一处新增拦截在下方「放行兜底」。
        # 开关 `FLUTE_TYPE_ALIGN` = enforce（默认）| observe（只审计）| off（摘除）。
        align_mode = type_align_mode()
        align_code, align_why, align_audit = "", "", 0
        if align_mode != "off":
            _align_ok, _acode, _awhy = type_alignment_check(msg_type)
            if not _align_ok:
                align_code, align_why = _acode, _awhy
                align_audit = record_convergence_audit(
                    reason_code=_acode, reason=_awhy, mode=align_mode,
                    decision=("refused" if align_mode == "enforce" else "observed"),
                    msg_type=msg_type, sender=sender, recipient=target_agent_id,
                    content=content, conn=conn,
                )
                print(f"[flute] type alignment: code={_acode} mode={align_mode} "
                      f"{sender} -> {to_name} type={msg_type} audit={align_audit}")

        # v2.5: Echo dedup at intake — skip if same sender+content within window
        if _check_echo(sender, content):
            conn.close()
            return self._send_json({"status": "echo_skipped"}, 200)

        # Check if recipient is online
        online_row = conn.execute(
            "SELECT 1 FROM flute_connections WHERE agent_id = ?", (target_agent_id,)
        ).fetchone()
        recipient_online = online_row is not None

        # ── v4.4 投递能力预检（设计 v1.1 §五·第 4 条）──
        # 用**接收方自己声明的** claimed_types 校验；strict 类型不可投递时
        # 立刻回报发送方「对方收不到」，不让它傻等。
        precheck = precheck_delivery_batch(conn, msg_type, [target_agent_id])
        if precheck["blocked"]:
            blocked_id, blocked_state = precheck["blocked"]
            conn.close()
            return self._send_json(
                undeliverable_payload(msg_type, to_name, blocked_id, blocked_state), 409
            )

        # Store message with to_name for bridge display
        msg_channel = f"dm:{min(sender, target_agent_id)}:{max(sender, target_agent_id)}"
        conversation_id = body.get("conversation_id", "")
        requested_conv = conversation_id   # 快照：下面会为新会话生成 id

        # ── v4.4 归属校验（设计 §L1）──────────────────────────────
        # 「这条消息是否属于收信方正在办的那一条任务？」
        #   否 ⇒ 拒绝 + 审计 ⇒ **不落库、不投递** ⇒ 接收方根本收不到 ⇒ 不处理、不回话。
        # 开关 `FLUTE_OWNERSHIP_GATE`：enforce（默认）/ observe（只记账）/ off（摘除）。
        gate_mode = ownership_gate_mode()
        if gate_mode != "off":
            _ok, _code, _why = validate_ownership(
                conn, sender=sender, recipient=target_agent_id, msg_type=msg_type,
                conversation_id=conversation_id, channel_id=msg_channel, body=body,
                recipient_label=to_name,
            )
            if _code != OWNERSHIP_OK:
                audit_id = record_ownership_rejection(
                    reason_code=_code, reason=_why, mode=gate_mode, msg_type=msg_type,
                    sender=sender, recipient=target_agent_id,
                    conversation_id=conversation_id, story_id=story_id,
                    parent_task_id=str(body.get("parent_task_id") or ""),
                    content=content, conn=conn,
                )
                print(f"[flute] ownership rejected: code={_code} mode={gate_mode} "
                      f"{sender} -> {to_name} conv={conversation_id or '-'} audit={audit_id}")
                if gate_mode == "enforce":
                    conn.close()
                    return self._send_json({
                        "error": "ownership_rejected",
                        "code": _code,
                        "reason": _why,
                        "conversation_id": conversation_id,
                        "audit_id": audit_id,
                    }, 409)

        term_mode = terminal_gate_mode()
        # v2.0: Server-side conversation management
        if not conversation_id:
            conversation_id = _generate_conv_id(sender)

        # ── v4.5 终态收敛判定（设计 §L3 ①）──────────────────────
        # ⚠️ 判定必须发生在既有状态机**推进之前**：`_check_conversation_limit`
        # 允许一条消息时会把 `last_type` 改写成当前类型 —— 用改写后的状态判
        # 「这条会话是不是已经关了」，会把「本条消息正在关闭」误判成「早就关了」
        # （deliver 自己会被自己拒掉）。
        # 关闭之后**任何**类型都不得再推进这条会话（含绕行类型 chat）：
        #   · 绕行类型 —— 既有状态机旁路不拦，本层拦（本卡唯一的新增拒绝）
        #   · 非绕行类型 —— 让既有那句拒绝原样出口（`error` / `reason` 逐字不变），
        #     本层只补 `code` + 审计（见下方 conversation_limit 分支）
        # 开关 `FLUTE_TERMINAL_GATE`：enforce（默认）/ observe（只审计）/ off。
        term_closed, term_code, term_why, term_receipt = False, "", "", None
        if term_mode != "off" and requested_conv:
            _tok, term_code, term_why, term_receipt = terminal_check(
                conn, msg_type=msg_type, conversation_id=requested_conv)
            term_closed = not _tok
            if term_closed:
                audit_id = record_convergence_audit(
                    reason_code=term_code, reason=term_why, mode=term_mode,
                    decision=("refused" if term_mode == "enforce" else "observed"),
                    msg_type=msg_type, sender=sender, recipient=target_agent_id,
                    conversation_id=requested_conv,
                    last_type=(term_receipt or {}).get("last_type", ""),
                    content=content, conn=conn,
                )
                print(f"[flute] terminal gate: code={term_code} mode={term_mode} "
                      f"{sender} -> {to_name} conv={requested_conv} "
                      f"type={msg_type} audit={audit_id}")
                if term_mode == "enforce" and SPEC.is_bypass(msg_type):
                    conn.close()
                    return self._send_json(refusal_envelope(
                        "conversation_limit", term_why,
                        conversation_id=requested_conv, code=term_code,
                        allowed_types=(term_receipt or {}).get("allowed_types", []),
                        receipt=term_receipt, audit_id=audit_id,
                    ), 409)

        # Always check/create conversation record (first message creates, subsequent enforce limits)
        allowed, reason = _check_conversation_limit(conversation_id, msg_type, sender, msg_channel, conn, content)
        if not allowed:
            _row = conversation_state(conn, conversation_id)
            _receipt = conversation_receipt(_row, msg_type=msg_type,
                                            conversation_id=conversation_id)
            # v4.5 会话收敛 · 加法部分：既有 `error` / `reason` / `conversation_id`
            # **逐字不动**（卡片约束），只在上面补 `code` / 合法类型 / 回执 / 审计号。
            _code = convergence_code(closed=term_closed,
                                     align_code=align_code, align_mode=align_mode,
                                     term_mode=term_mode)
            _audit = align_audit
            if align_code:
                # 未知类型：既有那句「指向错误类型」的话保留在前，精确诊断追加在后
                _why = f"{reason}［{align_why}］"
            elif term_closed:
                # 已关闭：既有那句「交付关闭」保留在前，追加「去哪儿开新会话」
                _why = (f"{reason}［{SPEC.terminal_rejection((term_receipt or {}).get('closed_type', ''))}］")
            else:
                _why = reason
            conn.close()
            return self._send_json(refusal_envelope(
                "conversation_limit", _why, conversation_id=conversation_id,
                code=_code,
                allowed_types=(_receipt["allowed_types"] if term_mode != "off" else None),
                receipt=(_receipt if term_mode != "off" else None),
                audit_id=_audit,
            ), 409)

        # 兜底（enforce）：既有状态机**放行**了本该拦下的消息 —— 未知类型，或
        # 「已关闭的会话 + 非绕行类型」在既有转移表上碰巧放行。拦下，但**不动**
        # `error`（沿用 `conversation_limit`），精确原因在加法字段 `code`。
        if align_mode == "enforce" and align_code:
            conn.close()
            return self._send_json(refusal_envelope(
                "conversation_limit", align_why, conversation_id=conversation_id,
                code=align_code, allowed_types=SPEC.message_type_names(),
                audit_id=align_audit,
            ), 409)
        if term_mode == "enforce" and term_closed:
            conn.close()
            return self._send_json(refusal_envelope(
                "conversation_limit", term_why,
                conversation_id=requested_conv, code=term_code,
                allowed_types=(term_receipt or {}).get("allowed_types", []),
                receipt=term_receipt,
            ), 409)
        cursor = conn.execute(
            "INSERT INTO flute_messages (channel_id, sender, content, msg_type, story_id, delivery_status, to_name, conversation_id, origin) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)",
            (msg_channel, sender, content, msg_type, story_id, to_name, conversation_id, origin)
        )
        msg_id = cursor.lastrowid
        row = conn.execute("SELECT * FROM flute_messages WHERE id = ?", (msg_id,)).fetchone()

        # v4.5 幂等账本：首投就记（重复投递查到的就是这一条）
        if idem_key:
            record_idempotency(
                idem_key=idem_key, sender=sender, msg_id=msg_id_raw,
                message_id=int(msg_id or 0), conversation_id=conversation_id,
                msg_type=msg_type, conn=conn,
            )

        # v4.5 终态落痕：本条消息让会话到达终态 ⇒ 记下关闭类型与时刻
        # （`FLUTE_TERMINAL_GATE=off` 时不落痕 ⇒ 库与拦截面一起回到既有形状）
        if term_mode != "off" and SPEC.is_terminal_type(msg_type):
            mark_conversation_closed(conversation_id, msg_type, conn=conn)

        conn.commit()

        # v4.4 宽容但记账：类型不在接收方声明内（且非 strict）→ 照投，但记一笔，
        # 供该客户端的会话注入报告「有 N 条未处理消息（类型 X，原因：适配器旧）」。
        for _acct_id in precheck["account"]:
            record_undeliverable(_acct_id, msg_type, conn=conn)
        # v4.5 会话回执（加法）：`FLUTE_TERMINAL_GATE=off` 时为 None ⇒ 响应回到既有形状
        receipt = (conversation_receipt(conversation_state(conn, conversation_id),
                                        msg_type=msg_type,
                                        conversation_id=conversation_id)
                   if term_mode != "off" else None)
        conn.close()

        msg_dict = dict(row)
        msg_dict["dm"] = True
        msg_dict["to"] = to_name
        msg_dict["type"] = msg_type  # v2.3: A2A session control type

        # Push to target agent via delayed queue
        _enqueue_delayed(target_agent_id, msg_dict)

        response = {
            "message_id": msg_id,
            "status": msg_dict["delivery_status"],
            "recipient": to_name,
            "recipient_online": recipient_online,
            "conversation_id": conversation_id,
            "dm": True,
        }
        if receipt is not None:
            # v4.5 会话回执（加法）：把会话状态摊开给发送方看 ⇒ 下一步能用什么
            # 类型一目了然，不必「被拒再改道」地试探。
            response["conversation"] = receipt
        if precheck["account"]:
            response["delivery_advisory"] = {
                "msg_type": msg_type,
                "recipients": precheck["account"],
                "note": "接收方适配器未声明支持该类型（历史类型保持宽容投递）；"
                        "已计入其未处理记账，并会在其协议状态里报告。",
            }
        return self._send_json(response, 201)

    # ═══════════════════════════════════════════════════════
    #  LEGACY ENDPOINTS (v1.0, preserved)
    # ═══════════════════════════════════════════════════════

    # ── Channel endpoints ──
    def _list_channels(self):
        conn = get_connection()
        rows = conn.execute(
            "SELECT id, name, description, created_by, created_at FROM flute_channels ORDER BY name"
        ).fetchall()
        conn.close()
        return self._send_json([dict(r) for r in rows])

    def _get_channel(self, channel_id):
        conn = get_connection()
        row = conn.execute(
            "SELECT id, name, description, created_by, created_at FROM flute_channels WHERE id = ?",
            (channel_id,)
        ).fetchone()
        conn.close()
        if not row:
            return self._send_error(404, "Channel not found")
        return self._send_json(dict(row))

    def _create_channel(self, body):
        channel_id = body.get("id", "").strip()
        name = body.get("name", "").strip()
        description = body.get("description", "")
        created_by = body.get("created_by", "unknown")

        if not channel_id or not name:
            return self._send_error(400, "id and name are required")

        conn = get_connection()
        try:
            conn.execute(
                "INSERT INTO flute_channels (id, name, description, created_by) VALUES (?, ?, ?, ?)",
                (channel_id, name, description, created_by)
            )
            conn.commit()
        except Exception as e:
            conn.close()
            return self._send_error(409, f"Channel already exists or error: {e}")

        conn.execute(
            "INSERT OR IGNORE INTO flute_members (channel_id, agent_id, role) VALUES (?, ?, 'owner')",
            (channel_id, created_by)
        )
        conn.commit()
        conn.close()

        return self._send_json({"id": channel_id, "name": name, "created": True}, 201)

    # ── Message endpoints ──
    def _send_message(self, channel_id, body):
        sender = body.get("sender", "unknown")
        content = body.get("content", "")
        # v2.3 (+ v4.3: `deliver`, with `done` kept as a deprecated alias):
        # accept `type`, fall back to msg_type.
        msg_type = body.get("type", body.get("msg_type", SPEC.default_message_type()))
        story_id = body.get("story_id", "")
        origin = body.get("origin", "")

        if not content.strip():
            return self._send_error(400, "content is required")

        # v2.0: Validate DM participants exist
        if channel_id.startswith("dm:"):
            parts = channel_id.split(":")
            if len(parts) >= 5:
                agent_a = f"{parts[1]}:{parts[2]}"
                agent_b = f"{parts[3]}:{parts[4]}"
                conn = get_connection()
                for agent in (agent_a, agent_b):
                    exists = conn.execute(
                        "SELECT 1 FROM flute_agents WHERE agent_id = ?", (agent,)
                    ).fetchone()
                    if not exists:
                        conn.close()
                        return self._send_error(404, f"Agent '{agent}' not found in Flute directory")
                conn.close()

        # v2.5: Echo dedup at intake — skip if same sender+content within window
        if _check_echo(sender, content):
            return self._send_json({"status": "echo_skipped"}, 200)

        # ── v4.5 幂等（设计 §L3 ②）—— 频道路径与点对点同一套规则 ──
        idem_mode = idempotency_mode()
        msg_id_raw = str(body.get("msg_id") or "").strip()
        idem_key = (idempotency_digest(sender, msg_id_raw)
                    if (idem_mode != "off" and msg_id_raw) else "")
        if idem_key:
            _ic = get_connection()
            prev = lookup_idempotency(idem_key, conn=_ic)
            if prev:
                record_convergence_audit(
                    reason_code=CONVERGENCE_DUPLICATE,
                    reason="同一 msg_id 重复投递：只处理一次（未重复落库、未重复投递、未重复推进状态）",
                    mode=idem_mode, decision="deduplicated", msg_type=msg_type,
                    sender=sender, recipient=channel_id,
                    conversation_id=prev["conversation_id"] or "",
                    idem_digest=idem_key, content=content, conn=_ic,
                )
                _ic.close()
                return self._send_json({
                    "message_id": prev["message_id"],
                    "status": "duplicate",
                    "duplicate": True,
                    "channel_id": channel_id,
                    "conversation_id": prev["conversation_id"] or "",
                    "reason": "同一 msg_id 重复投递：只处理一次（返回首投的消息 id）",
                }, 200)
            _ic.close()

        # ── v4.5 类型对齐（设计 §L3 ③）—— 频道路径与点对点同一套规则 ──
        # 未知类型既有状态机本来就会拒 ⇒ 本层**不另造拒绝码**，只在既有拒绝上加
        # 加法键（`code` / `allowed_types`）；唯一新增拦截在下方「放行兜底」。
        align_mode = type_align_mode()
        align_code, align_why, align_audit = "", "", 0
        if align_mode != "off":
            _align_ok, _acode, _awhy = type_alignment_check(msg_type)
            if not _align_ok:
                align_code, align_why = _acode, _awhy
                _ac = get_connection()
                align_audit = record_convergence_audit(
                    reason_code=_acode, reason=_awhy, mode=align_mode,
                    decision=("refused" if align_mode == "enforce" else "observed"),
                    msg_type=msg_type, sender=sender,
                    recipient=channel_id, content=content, conn=_ac,
                )
                _ac.close()
                print(f"[flute] type alignment: code={_acode} mode={align_mode} "
                      f"{sender} -> {channel_id} type={msg_type} audit={align_audit}")

        # ── v4.4 投递能力预检 ──
        # 私聊（单一接收方）→ 不可投递即拒（回报发送方）；
        # 频道广播（多接收方）→ 不能因一个成员旧就拒发全员，改为记账 + 回执提醒。
        recipients = _recipients_for_channel(channel_id, sender)
        precheck = {"blocked": None, "account": [], "refused": []}
        if recipients:
            _pc = get_connection()
            precheck = precheck_delivery_batch(_pc, msg_type, recipients)
            _pc.close()
        if channel_id.startswith("dm:") and len(recipients) == 1 and precheck["blocked"]:
            blocked_id, blocked_state = precheck["blocked"]
            _lc = get_connection()
            _row = _lc.execute(
                "SELECT display_name FROM flute_agents WHERE agent_id = ?", (blocked_id,)
            ).fetchone()
            _lc.close()
            label = _row["display_name"] if _row else blocked_id
            return self._send_json(
                undeliverable_payload(msg_type, label, blocked_id, blocked_state), 409
            )

        requested_conv = body.get("conversation_id", "")
        conversation_id = requested_conv or _generate_conv_id(sender)
        conn = get_connection()

        term_mode = terminal_gate_mode()

        # ── v4.5 终态收敛判定（设计 §L3 ①）—— 与点对点同一套规则、同一时机 ──
        # ⚠️ 必须在既有状态机推进之前判定（`_check_conversation_limit` 会改写
        # `last_type`）；只对**显式引用已有会话**的消息生效 —— 不带 conversation_id
        # 就是新会话。绕行类型（chat）既有旁路不拦，本层拦；非绕行类型让既有那句
        # 拒绝原样出口，本层只补 `code`。
        term_closed, term_code, term_why, term_receipt = False, "", "", None
        if term_mode != "off" and requested_conv:
            _tok, term_code, term_why, term_receipt = terminal_check(
                conn, msg_type=msg_type, conversation_id=requested_conv)
            term_closed = not _tok
            if term_closed:
                audit_id = record_convergence_audit(
                    reason_code=term_code, reason=term_why, mode=term_mode,
                    decision=("refused" if term_mode == "enforce" else "observed"),
                    msg_type=msg_type, sender=sender, recipient=channel_id,
                    conversation_id=requested_conv,
                    last_type=(term_receipt or {}).get("last_type", ""),
                    content=content, conn=conn,
                )
                print(f"[flute] terminal gate: code={term_code} mode={term_mode} "
                      f"{sender} -> {channel_id} conv={requested_conv} "
                      f"type={msg_type} audit={audit_id}")
                if term_mode == "enforce" and SPEC.is_bypass(msg_type):
                    conn.close()
                    return self._send_json(refusal_envelope(
                        "conversation_limit", term_why,
                        conversation_id=requested_conv, code=term_code,
                        allowed_types=(term_receipt or {}).get("allowed_types", []),
                        receipt=term_receipt, audit_id=audit_id,
                    ), 409)

        # A2A v4.1: channel endpoint now enforces the same state machine as
        # point-to-point. chat bypasses (allowed without tracking).
        # v4.4: 绕过类型由真源判定（state_machine.bypass）。
        if not SPEC.is_bypass(msg_type):
            allowed, reason = _check_conversation_limit(conversation_id, msg_type, sender, channel_id, conn, content)
            if not allowed:
                _row = conversation_state(conn, conversation_id)
                _receipt = conversation_receipt(_row, msg_type=msg_type,
                                                conversation_id=conversation_id)
                # v4.5 会话收敛 · 加法部分：既有 `error` / `reason` / `conversation_id`
                # **逐字不动**，只补 `code` / 合法类型 / 回执 / 审计号。
                _code = convergence_code(closed=term_closed,
                                         align_code=align_code, align_mode=align_mode,
                                         term_mode=term_mode)
                _audit = align_audit
                if align_code:
                    _why = f"{reason}［{align_why}］"
                elif term_closed:
                    _why = (f"{reason}［{SPEC.terminal_rejection((term_receipt or {}).get('closed_type', ''))}］")
                else:
                    _why = reason
                conn.close()
                return self._send_json(refusal_envelope(
                    "conversation_limit", _why, conversation_id=conversation_id,
                    code=_code,
                    allowed_types=(_receipt["allowed_types"] if term_mode != "off" else None),
                    receipt=(_receipt if term_mode != "off" else None),
                    audit_id=_audit,
                ), 409)

        # 兜底（enforce）：既有状态机放行了本该拦下的消息（未知类型 / 已关闭会话
        # 在既有转移表上碰巧放行）⇒ 拦下，但**不动** `error`。
        if align_mode == "enforce" and align_code:
            conn.close()
            return self._send_json(refusal_envelope(
                "conversation_limit", align_why, conversation_id=conversation_id,
                code=align_code, allowed_types=SPEC.message_type_names(),
                audit_id=align_audit,
            ), 409)
        if term_mode == "enforce" and term_closed:
            conn.close()
            return self._send_json(refusal_envelope(
                "conversation_limit", term_why,
                conversation_id=requested_conv, code=term_code,
                allowed_types=(term_receipt or {}).get("allowed_types", []),
                receipt=term_receipt,
            ), 409)
        cursor = conn.execute(
            "INSERT INTO flute_messages (channel_id, sender, content, msg_type, story_id, conversation_id, origin) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (channel_id, sender, content, msg_type, story_id, conversation_id, origin)
        )
        msg_id = cursor.lastrowid

        row = conn.execute(
            "SELECT * FROM flute_messages WHERE id = ?", (msg_id,)
        ).fetchone()
        
        # DM channel → 自动补 to_name（根据 sender 判断真正接收方）
        to_name = ""
        if channel_id.startswith("dm:"):
            parts = channel_id.split(":")
            # dm:fw1:name1:fw2:name2 → 两方 agent_id
            if len(parts) >= 5:
                agent_a = f"{parts[1]}:{parts[2]}"
                agent_b = f"{parts[3]}:{parts[4]}"
                # sender 是 agent_a 则接收方是 agent_b，反之亦然
                recipient_id = agent_b if sender == agent_a else agent_a
                agent_row = conn.execute(
                    "SELECT display_name FROM flute_agents WHERE agent_id=?",
                    (recipient_id,)
                ).fetchone()
                if agent_row:
                    to_name = agent_row[0]
                    conn.execute(
                        "UPDATE flute_messages SET to_name=? WHERE id=?",
                        (to_name, msg_id)
                    )
        # v4.4 宽容但记账（频道广播场景同样适用于历史类型）
        for _acct_id in precheck["account"]:
            record_undeliverable(_acct_id, msg_type, conn=conn)

        # v4.5 幂等账本：首投就记（重复投递查到的就是这一条）
        if idem_key:
            record_idempotency(
                idem_key=idem_key, sender=sender, msg_id=msg_id_raw,
                message_id=int(msg_id or 0), conversation_id=conversation_id,
                msg_type=msg_type, conn=conn,
            )

        # v4.5 终态落痕：本条消息让会话到达终态 ⇒ 记下关闭类型与时刻
        # （`FLUTE_TERMINAL_GATE=off` 时不落痕 ⇒ 库与拦截面一起回到既有形状）
        if term_mode != "off" and SPEC.is_terminal_type(msg_type):
            mark_conversation_closed(conversation_id, msg_type, conn=conn)

        # v4.5 会话回执（加法）：`FLUTE_TERMINAL_GATE=off` 时为 None ⇒ 响应回到既有形状
        receipt = (conversation_receipt(conversation_state(conn, conversation_id),
                                        msg_type=msg_type,
                                        conversation_id=conversation_id)
                   if term_mode != "off" else None)
        conn.commit()
        conn.close()

        msg_dict = dict(row)
        msg_dict["type"] = msg_type  # v2.3
        if receipt is not None:
            msg_dict["conversation"] = receipt   # v4.5 会话回执（加法）

        _notify_channel(channel_id, msg_dict)

        if precheck["account"]:
            msg_dict["delivery_advisory"] = {
                "msg_type": msg_type,
                "recipients": precheck["account"],
                "note": "部分接收方适配器未声明支持该类型（历史类型保持宽容投递）；已记账。",
            }
        elif precheck["refused"]:
            # 广播里有人是 strict 类型不可投递：频道端**不拒发**（一个成员旧不该
            # 拦住全员），但必须把「这几位收不到」明确回报给发送方 —— 静默丢投递
            # 正是本次故障的根因（设计 v1.1 §五第 4 条）。
            msg_dict["delivery_advisory"] = {
                "msg_type": msg_type,
                "recipients": list(precheck["refused"]),
                "strict_refused": True,
                "note": (
                    "广播已发出，但以下成员的适配器未声明支持该类型"
                    "（strict）→ 他们收不到这条消息；请让其升级适配器后重发，"
                    "差异清单见 /api/v1/diagnose。"
                ),
            }
        return self._send_json(msg_dict, 201)

    def _get_messages(self, channel_id, qs):
        since = qs.get("since", [None])[0]
        limit = int(qs.get("limit", [50])[0])

        conn = get_connection()
        if since:
            rows = conn.execute(
                "SELECT * FROM flute_messages WHERE channel_id = ? AND id > ? ORDER BY id ASC LIMIT ?",
                (channel_id, int(since), limit)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM flute_messages WHERE channel_id = ? ORDER BY id DESC LIMIT ?",
                (channel_id, limit)
            ).fetchall()
        conn.close()

        messages = [dict(r) for r in rows]
        if not since:
            messages.reverse()

        return self._send_json(messages)

    def _link_story(self, msg_id, body):
        story_id = body.get("story_id", "")
        if not story_id:
            return self._send_error(400, "story_id is required")

        conn = get_connection()
        conn.execute(
            "UPDATE flute_messages SET story_id = ? WHERE id = ?",
            (story_id, int(msg_id))
        )
        conn.commit()
        conn.close()

        return self._send_json({"message_id": int(msg_id), "story_id": story_id, "linked": True})

    def _get_story_messages(self, story_id):
        conn = get_connection()
        rows = conn.execute(
            "SELECT * FROM flute_messages WHERE story_id = ? ORDER BY created_at ASC",
            (story_id,)
        ).fetchall()
        conn.close()

        return self._send_json([dict(r) for r in rows])

    # ── Member endpoints ──
    def _add_member(self, channel_id, body):
        agent_id = body.get("agent_id", "").strip()
        role = body.get("role", "member")

        if not agent_id:
            return self._send_error(400, "agent_id is required")

        conn = get_connection()
        conn.execute(
            "INSERT OR REPLACE INTO flute_members (channel_id, agent_id, role) VALUES (?, ?, ?)",
            (channel_id, agent_id, role)
        )
        conn.commit()
        conn.close()

        return self._send_json({"channel_id": channel_id, "agent_id": agent_id, "joined": True})

    def _list_members(self, channel_id):
        conn = get_connection()
        rows = conn.execute(
            "SELECT channel_id, agent_id, role, joined_at FROM flute_members WHERE channel_id = ?",
            (channel_id,)
        ).fetchall()
        conn.close()
        return self._send_json([dict(r) for r in rows])

    def _remove_member(self, channel_id, agent_id):
        conn = get_connection()
        conn.execute(
            "DELETE FROM flute_members WHERE channel_id = ? AND agent_id = ?",
            (channel_id, agent_id)
        )
        conn.commit()
        conn.close()

        return self._send_json({"channel_id": channel_id, "agent_id": agent_id, "removed": True})

# ═══════════════════════════════════════════════════════
#  v3.0 WebSocket endpoint
# ═══════════════════════════════════════════════════════

_ws_connections: dict[str, "websockets.WebSocketServerProtocol"] = {}
_ws_lock = threading.Lock()

_ws_refcount: dict[str, int] = {}  # track active connection count per agent_id


async def _ws_handler(websocket, path=None):
    """WebSocket connection handler — agent-level, token-authenticated.
    
    Uses asyncio.Queue (not queue.Queue) to avoid blocking the event loop.
    Messages are pushed from _delayed_worker via _ws_notify_agent → run_coroutine_threadsafe.
    
    Compatible with websockets >= 9.0 (path parameter optional for 13+).
    """
    # Parse token from path query string (works with both old and new websockets API)
    if hasattr(websocket, "request") and websocket.request is not None:
        req_path = websocket.request.path
    else:
        req_path = getattr(websocket, "path", path or "/")
    qs = parse_qs(req_path.split("?")[1]) if "?" in req_path else {}
    token = qs.get("token", [""])[0]

    if not token:
        await websocket.close(4001, "Missing token")
        return

    agent = verify_agent_token(token)
    if not agent:
        await websocket.close(4002, "Invalid token")
        return

    agent_id = agent["agent_id"]
    display_name = agent["display_name"]
    framework = agent.get("framework", "hermes" if agent_id.startswith("hermes:") else "shepherd")

    # Auto-register / dynamic join (same as SSE)
    conn = get_connection()
    existing = conn.execute(
        "SELECT 1 FROM flute_agents WHERE agent_id = ?", (agent_id,)
    ).fetchone()
    if not existing:
        conn.execute(
            "INSERT OR IGNORE INTO flute_agents (agent_id, display_name, framework, flute_token) VALUES (?, ?, ?, ?)",
            (agent_id, display_name, framework, token)
        )
        print(f"[flute] WS dynamic join: {agent_id} ({display_name})")
    conn.execute("DELETE FROM flute_tokens WHERE token = ?", (token,))
    conn.commit()
    conn.close()

    # Register connection + create message queue (thread-safe queue.Queue, like SSE)
    msg_queue: queue.Queue = queue.Queue(maxsize=500)
    with _ws_lock:
        _ws_connections[agent_id] = websocket
        _ws_refcount[agent_id] = _ws_refcount.get(agent_id, 0) + 1

    conn = get_connection()
    conn.execute(
        "INSERT OR REPLACE INTO flute_connections (agent_id, connected_at) VALUES (?, datetime('now','localtime'))",
        (agent_id,)
    )
    conn.commit()
    conn.close()

    print(f"[flute] WS connected: {agent_id} ({display_name})")

    # v4.4: 记录「本次连接尚未协商」—— 老客户端不握手时服务端也不报错，
    # 但状态可查（/api/v1/agents 里 status=unnegotiated）。
    begin_adapter_connection(agent_id)

    # v4.4: 连接首帧下发 hello（协议版本 / 类型集 / 状态机 / 别名 / 契约指纹）。
    # 兼容性说明：hello 挂在既有 `connected` 帧的 data 里，而不是单独发一帧
    # 新 event —— 既有适配器（Hermes / Shepherd）对未知 event 帧会退化成
    # 「缺 type 的 chat」去解析，单独发帧会给线上网关制造假消息。
    await websocket.send(json.dumps({
        "event": "connected",
        "data": {
            "agent_id": agent_id,
            "display_name": display_name,
            "protocol_version": SPEC.version,
            "contract_fingerprint": SPEC.fingerprint,
            "hello": SPEC.hello_payload(),
        },
    }, ensure_ascii=False))

    # Replay pending messages
    await _ws_replay_pending(agent_id, websocket)

    # Start a background task to pump messages from the queue
    async def pump_messages():
        import sys
        loop = asyncio.get_running_loop()
        pump_count = 0

        def _mark_delivered(msg_json: str, agent: str) -> None:
            """Mark a message as delivered after successful WS send."""
            try:
                data = json.loads(msg_json)
                msg_id = data.get("id")
                if msg_id:
                    conn = get_connection()
                    conn.execute(
                        "UPDATE flute_messages SET delivery_status = 'delivered' WHERE id = ?",
                        (msg_id,)
                    )
                    conn.commit()
                    conn.close()
            except Exception:
                pass  # best-effort; don't crash the pump on DB errors

        while True:
            try:
                # queue.Queue.get() is blocking → run in thread executor
                msg = await loop.run_in_executor(None, msg_queue.get, True, 30)
                await websocket.send(msg)
                # Mark as delivered to prevent replay on reconnect
                await loop.run_in_executor(None, _mark_delivered, msg, agent_id)
                pump_count += 1
                if pump_count <= 3 or pump_count % 50 == 0:
                    sys.stderr.write(f"[flute-dbg] pump_messages: sent #{pump_count} to {agent_id} (qsize={msg_queue.qsize()})\n")
                    sys.stderr.flush()
            except queue.Empty:
                # No message for 30s → ping to keep connection alive
                if pump_count > 0:
                    sys.stderr.write(f"[flute-dbg] pump_messages: idle 30s for {agent_id}, pinging (sent {pump_count} msgs)\n")
                    sys.stderr.flush()
                try:
                    await websocket.ping()
                except websockets.ConnectionClosed:
                    break
            except websockets.ConnectionClosed:
                sys.stderr.write(f"[flute-dbg] pump_messages: connection closed for {agent_id} after {pump_count} msgs\n")
                sys.stderr.flush()
                break

    pump_task = asyncio.create_task(pump_messages())

    # v4.4: 入站帧读取任务 —— 只处理 hello_ack（握手），其余帧忽略。
    # 之前 WS 是单向的（服务端只发），协议协商需要客户端能回一句话。
    async def read_frames():
        while True:
            try:
                raw = await websocket.recv()
            except websockets.ConnectionClosed:
                break
            except Exception:
                break
            if isinstance(raw, (bytes, bytearray)):
                try:
                    raw = raw.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            try:
                data = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            ack = normalize_hello_ack(data)
            if ack is None:
                continue  # 非握手帧：忽略（保持既有单向行为不变）
            try:
                report = handle_hello_ack(agent_id, ack)
                await websocket.send(json.dumps({
                    "event": PROTOCOL_STATUS_EVENT,
                    "data": report,
                }, ensure_ascii=False))
            except websockets.ConnectionClosed:
                break
            except Exception as exc:  # 握手失败不能弄死连接
                print(f"[flute] handshake error for {agent_id}: {exc!r}")

    read_task = asyncio.create_task(read_frames())

    # Store queue so _ws_notify_agent can push to it
    with _ws_lock:
        # Use a separate dict to track queues per agent_id
        _ws_queues_by_agent[agent_id] = msg_queue

    try:
        await pump_task
    except websockets.ConnectionClosed:
        pass
    finally:
        pump_task.cancel()
        read_task.cancel()
        with _ws_lock:
            # Pop old connection; keep newer connection if a reconnect happened
            if _ws_connections.get(agent_id) is websocket:
                _ws_connections.pop(agent_id, None)
                _ws_queues_by_agent.pop(agent_id, None)
            _ws_refcount[agent_id] = max(0, _ws_refcount.get(agent_id, 1) - 1)
            remaining = _ws_refcount.get(agent_id, 0)
            # Clean up zero-count entries
            if remaining == 0:
                _ws_refcount.pop(agent_id, None)
        # Only delete from DB when no more connections remain for this agent
        if remaining == 0:
            conn = get_connection()
            conn.execute("DELETE FROM flute_connections WHERE agent_id = ?", (agent_id,))
            conn.commit()
            conn.close()
        print(f"[flute] WS disconnected: {agent_id}{' (all gone)' if remaining == 0 else f' ({remaining} remaining)'}")


# Agent-level queues for message pumping (thread-safe queue.Queue, same as SSE)
_ws_queues_by_agent: dict[str, "queue.Queue"] = {}


async def _ws_replay_pending(agent_id: str, websocket):
    """Replay pending messages for an agent over WebSocket."""
    try:
        conn = get_connection()
        rows = conn.execute("""
            SELECT m.*, a.display_name as sender_name
            FROM flute_messages m
            LEFT JOIN flute_agents a ON a.agent_id = m.sender
            WHERE m.delivery_status = 'pending'
            AND m.channel_id LIKE 'dm:%'
            AND m.channel_id LIKE '%' || ? || '%'
            AND m.sender != ?
            ORDER BY m.id ASC
        """, (agent_id, agent_id)).fetchall()

        if not rows:
            print(f"[flute] WS replay: 0 pending messages for {agent_id}")
            conn.close()
            return

        print(f"[flute] WS replay: found {len(rows)} pending for {agent_id}, sending...")
        replayed_ids = []
        for row in rows:
            msg = dict(row)
            msg["replayed"] = True
            replayed_ids.append(msg["id"])
            await websocket.send(json.dumps(msg, ensure_ascii=False))

        if replayed_ids:
            placeholders = ",".join("?" * len(replayed_ids))
            conn.execute(
                f"UPDATE flute_messages SET delivery_status = 'replayed' WHERE id IN ({placeholders})",
                replayed_ids
            )
            conn.commit()
            print(f"[flute] WS replayed {len(replayed_ids)} pending messages for {agent_id}")

        conn.close()
    except Exception as e:
        print(f"[flute] WS replay error for {agent_id}: {e}")


def _ws_notify_agent(agent_id: str, msg_json: str):
    """Push a message to an agent's WebSocket connection (called from _delayed_worker thread).

    Uses thread-safe queue.Queue.put_nowait() — same pattern as SSE push.
    """
    import sys
    with _ws_lock:
        q = _ws_queues_by_agent.get(agent_id)
    if q is None:
        sys.stderr.write(f"[flute-dbg] _ws_notify_agent: NO QUEUE for {agent_id}\n")
        sys.stderr.flush()
        return
    try:
        q.put_nowait(msg_json)
        sys.stderr.write(f"[flute-dbg] _ws_notify_agent: queued to {agent_id} (qsize={q.qsize()})\n")
        sys.stderr.flush()
    except queue.Full:
        sys.stderr.write(f"[flute-dbg] _ws_notify_agent: QUEUE FULL for {agent_id}\n")
        sys.stderr.flush()


def _start_ws_server(host: str, port: int):
    """Start WebSocket server in a background thread."""
    async def _run():
        # websockets >= 13: serve(handler), < 13: serve(handler, host, port)
        # Use serve() as context manager (supported since 9.0)
        try:
            async with websockets.serve(_ws_handler, host, port):
                await asyncio.Future()  # run forever
        except TypeError:
            # Fallback for older websockets: serve(ws_handler, host, port, ...)
            server = await websockets.serve(_ws_handler, host, port)
            await asyncio.Future()  # run forever

    def _thread_target():
        asyncio.run(_run())

    t = threading.Thread(target=_thread_target, daemon=True, name="flute-ws")
    t.start()


def main():
    global ADMIN_TOKEN

    parser = argparse.ArgumentParser(description="牧笛服务器 · Flute Post Server v2.1")
    parser.add_argument("--port", type=int, default=8765, help="Server port (default: 8765)")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--ws-port", type=int, default=None, help="WebSocket port (default: same as --port)")
    args = parser.parse_args()

    init_db()

    # Generate or read admin token
    admin_file = os.path.join(os.path.dirname(__file__), ".admin_token")
    if os.path.exists(admin_file):
        with open(admin_file, "r") as f:
            ADMIN_TOKEN = f.read().strip()
    else:
        ADMIN_TOKEN = _generate_token(prefix="admin_")
        with open(admin_file, "w") as f:
            f.write(ADMIN_TOKEN)
        os.chmod(admin_file, 0o600)

    server = ThreadingHTTPServer((args.host, args.port), FluteHandler)
    print(f"🎵 牧笛启动 · Flute Post v3.0 running on http://{args.host}:{args.port}")
    print(f"   Web UI:  http://localhost:{args.port}")
    print(f"   API:     http://localhost:{args.port}/api/v1")
    print(f"   DB:      {DB_PATH}")
    print(f"   Admin:   {ADMIN_TOKEN[:16]}... (saved to .admin_token)")

    # ── WebSocket server (v3.0) ──────────────────────────
    ws_port = args.ws_port or (args.port + 1)  # default: HTTP port + 1, avoid conflict
    if HAS_WEBSOCKETS:
        _start_ws_server(args.host, ws_port)
        print(f"   WS:      ws://localhost:{ws_port}/ws")
    else:
        print(f"   WS:      disabled (pip install websockets)")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n🛑 牧笛关闭 · Flute Post stopped")
        server.shutdown()


if __name__ == "__main__":
    main()
