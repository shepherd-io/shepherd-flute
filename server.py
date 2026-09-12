#!/usr/bin/env python3
"""牧笛服务器 · Flute Post Server — REST API + WebSocket + Web UI  v3.0

Usage:
    python server.py              # default: 0.0.0.0:8765 (HTTP), 8766 (WS)
    python server.py --port 9000  # custom port

v3.1: A2A v4.3 — 消息类型 `deliver`（交付结果）取代 `done`；`done` 保留为
      deprecated 兼容别名，两者在状态机中视为同一类型（不因改名改变语义）。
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
from db import get_connection, init_db, DB_PATH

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
    rows = conn.execute(
        "SELECT c.conversation_id, m.content FROM flute_conversations c "
        "JOIN flute_messages m ON m.conversation_id = c.conversation_id "
        "AND m.msg_type = 'request' "
        "WHERE c.msg_type = 'request' AND c.initiator = ? AND c.channel_id = ? "
        "AND COALESCE(c.last_type, '') NOT IN ('deliver', 'done', 'answer')",
        (sender, channel_id)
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
MAX_FEEDBACK = 3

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
DELIVER = "deliver"
DELIVER_ALIASES = ("deliver", "done")  # primary first; `done` = deprecated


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
    if msg_type == "chat":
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
        if msg_type not in ("task", "query", "request"):
            if own_conn:
                conn.close()
            return (False, "新对话只能用 task(协作)、query(咨询) 或 request(提需求) 开启")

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

    # ── State machine transition table ──
    # A2A v4.3: `deliver` with `done` as a deprecated alias — the two names are
    # ONE class here, so every row below accepts both (交术语改名不改语义).
    allowed = False
    reason = ""

    if last_type == "task":
        allowed = msg_type in ("feedback",) + DELIVER_ALIASES
        reason = "收到任务后请用 feedback(有疑问) 或 deliver(交付结果，含失败) 回复"
    elif last_type == "request":
        allowed = msg_type in ("feedback",) + DELIVER_ALIASES
        reason = "收到需求后请用 feedback(有疑问) 或 deliver(交付结果，含失败) 回复"
    elif last_type == "feedback":
        allowed = (msg_type == "reply")
        reason = "收到反馈后请用 reply 明确回答"
    elif last_type == "reply":
        allowed = msg_type in ("feedback",) + DELIVER_ALIASES
        reason = "收到回复后请用 deliver 交付或 feedback 提出新问题"
    elif last_type == "query":
        allowed = (msg_type == "answer")
        reason = "收到咨询后请用 answer 回复一次"
    elif last_type == "answer":
        allowed = False
        reason = "咨询对话已通过 answer 关闭"
    elif last_type in DELIVER_ALIASES:
        allowed = False
        reason = "对话已通过 deliver 交付关闭（done 为兼容别名）"
    else:
        # Unknown/legacy state — treat as closed to be safe.
        allowed = False
        reason = "对话状态未知，无法继续"

    # feedback hard limit (v4.1: replaces task 6-round limit)
    if allowed and msg_type == "feedback" and feedback_count >= MAX_FEEDBACK:
        allowed = False
        reason = f"反馈已达上限({MAX_FEEDBACK}次)，请基于已有信息用 deliver 提交"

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
    def _list_agents(self, qs):
        """List registered agents. Optional ?name=xxx filter."""
        conn = get_connection()
        name_filter = qs.get("name", [None])[0]
        if name_filter:
            row = conn.execute(
                "SELECT agent_id, display_name, framework, created_at FROM flute_agents WHERE display_name = ?",
                (name_filter,)
            ).fetchone()
            conn.close()
            if not row:
                return self._send_error(404, f"Agent '{name_filter}' not found")
            return self._send_json(dict(row))
        else:
            rows = conn.execute(
                "SELECT agent_id, display_name, framework, created_at FROM flute_agents ORDER BY display_name"
            ).fetchall()
            conn.close()
            # Also include online status
            result = []
            conn2 = get_connection()
            online = {r["agent_id"] for r in conn2.execute("SELECT agent_id FROM flute_connections").fetchall()}
            conn2.close()
            for r in rows:
                d = dict(r)
                d["online"] = d["agent_id"] in online
                result.append(d)
            return self._send_json(result)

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
        msg_type = body.get("type", body.get("msg_type", "chat"))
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

        # v2.5: Echo dedup at intake — skip if same sender+content within window
        if _check_echo(sender, content):
            conn.close()
            return self._send_json({"status": "echo_skipped"}, 200)

        # Check if recipient is online
        online_row = conn.execute(
            "SELECT 1 FROM flute_connections WHERE agent_id = ?", (target_agent_id,)
        ).fetchone()
        recipient_online = online_row is not None

        # Store message with to_name for bridge display
        msg_channel = f"dm:{min(sender, target_agent_id)}:{max(sender, target_agent_id)}"
        conversation_id = body.get("conversation_id", "")
        
        # v2.0: Server-side conversation management
        if not conversation_id:
            conversation_id = _generate_conv_id(sender)
        
        # Always check/create conversation record (first message creates, subsequent enforce limits)
        allowed, reason = _check_conversation_limit(conversation_id, msg_type, sender, msg_channel, conn, content)
        if not allowed:
            conn.close()
            return self._send_json({
                "error": "conversation_limit",
                "reason": reason,
                "conversation_id": conversation_id,
            }, 409)
        cursor = conn.execute(
            "INSERT INTO flute_messages (channel_id, sender, content, msg_type, story_id, delivery_status, to_name, conversation_id, origin) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)",
            (msg_channel, sender, content, msg_type, story_id, to_name, conversation_id, origin)
        )
        msg_id = cursor.lastrowid
        row = conn.execute("SELECT * FROM flute_messages WHERE id = ?", (msg_id,)).fetchone()
        conn.commit()
        conn.close()

        msg_dict = dict(row)
        msg_dict["dm"] = True
        msg_dict["to"] = to_name
        msg_dict["type"] = msg_type  # v2.3: A2A session control type

        # Push to target agent via delayed queue
        _enqueue_delayed(target_agent_id, msg_dict)

        return self._send_json({
            "message_id": msg_id,
            "status": msg_dict["delivery_status"],
            "recipient": to_name,
            "recipient_online": recipient_online,
            "conversation_id": conversation_id,
            "dm": True,
        }, 201)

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
        msg_type = body.get("type", body.get("msg_type", "chat"))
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

        conversation_id = body.get("conversation_id", "")
        if not conversation_id:
            conversation_id = _generate_conv_id(sender)
        conn = get_connection()
        # A2A v4.1: channel endpoint now enforces the same state machine as
        # point-to-point. chat bypasses (allowed without tracking).
        if msg_type != "chat":
            allowed, reason = _check_conversation_limit(conversation_id, msg_type, sender, channel_id, conn, content)
            if not allowed:
                conn.close()
                return self._send_json({
                    "error": "conversation_limit",
                    "reason": reason,
                    "conversation_id": conversation_id,
                }, 409)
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
        conn.commit()
        conn.close()

        msg_dict = dict(row)
        msg_dict["type"] = msg_type  # v2.3

        _notify_channel(channel_id, msg_dict)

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

    # Send connected event
    await websocket.send(json.dumps({
        "event": "connected",
        "data": {"agent_id": agent_id, "display_name": display_name}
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
