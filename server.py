#!/usr/bin/env python3
"""牧笛服务器 · Flute Post Server — REST API + WebSocket + Web UI  v3.0

Usage:
    python server.py              # default: 0.0.0.0:8765 (HTTP), 8766 (WS)
    python server.py --port 9000  # custom port

v5.3: 工具进度可见（服务端）—— 新增事件类型 `agent_progress` 与
      `POST /api/v1/conversations/{id}/progress`。进度只写 `events.db`
      （**不写 `flute_messages`、不占 seq、不进状态机**），保留 7 天。
      **人类门禁**：会话里除上报方之外没有真人 ⇒ 204 且一个字都不写
      （A2A 一律不发：进度只给人看）。前端渲染与适配器上报由后续卡片负责。
v5.2: 推送延迟按**方向**分档 + 独立回声窗口 —— 12 秒延迟本来是为 A2A 防回环
      加的（两个智能体高速乒乓会烧 token、互相刷屏、上下文互污），却把
      「人 → 智能体」也一起拖成了 12 秒（实测落库→适配器 12.27 / 12.38 / 13.03s，
      同一台机器上飞书同链路 1.7s）。现在：
        · 智能体 → 智能体 = `FLUTE_A2A_DELAY_SECONDS`（默认 12，语义不变）
        · 人 → 智能体 = `FLUTE_H2A_DELAY_SECONDS`（默认 0）；收件方是**人**一律人档
        · 内容层回声去重 = `FLUTE_ECHO_WINDOW`（默认 12），与推送延迟**解耦**
          （旧 `FLUTE_DELAY_SECONDS` 已废弃：显式设置时只覆盖上面两档延迟）
      延迟队列从「取一条 → `time.sleep` 到底」改为**最小堆 + 条件变量**：按
      `send_at` 出堆，一条 12s 的 A2A 消息不再堵住紧随其后的人消息；同一收件方
      保序（堆内 `seq` 保证同刻先入先出），不同收件方互不阻塞。投递层新增
      **msg_id 幂等**（同收件方同 msg_id 只推一次），防回环不再只靠时间窗。
v5.1: 事件账本（P0-A，设计 §八 事件模型）—— 事件是**独立文件** `$FLUTE_DATA_DIR/events.db`
      （WAL / 0600 / 30 天滚动删），不进 `flute.db`（写热点 + 生命周期不同）。
      新增 `GET /api/v1/conversations/{id}/events?after_id=&limit=`（增量读）与
      `/stream?after_id=`（SSE：先补发历史再推新，15s 一次 `: ping`，断线靠 after_id 重放）。
      写入时机：消息**落库并 commit 之后**写一条 `kind=message`（payload = `message_payload()`
      原样）；其余 kind 本期只提供 `append_event()`，适配器上报留 P1。
v3.1: A2A v4.3 — 消息类型 `deliver`（交付结果）取代 `done`；`done` 保留为
      deprecated 兼容别名，两者在状态机中视为同一类型（不因改名改变语义）。
v4.12: 并发写可靠性 —— 写冲突不再表现为「连接被拔」。原先 `INSERT INTO
       flute_messages` 抛 `sqlite3.OperationalError: database is locked` 时**沿栈
       上抛**，`socketserver` 直接关连接 ⇒ 发送方拿到 `ConnectionResetError`，
       **拿不到落库结果**（无从判断消息有没有落库）。三处收口：① 所有连接走
       `db._connect()`（WAL ＋ 显式 `busy_timeout`，`FLUTE_DB_BUSY_TIMEOUT_MS`）
       ⇒ 写者**排队**而不是立刻失败；② 请求边界把 `OperationalError` 兜成
       **503 ＋ `code=db_busy` ＋ `retryable`**（＋ ERROR 日志／尽力而为的审计），
       落库段**有界**重试，「503 ⇔ 本次未落库」；③ 注册路径不再把写冲突伪报成
       `409 already exists`（伪 409 会让调用方跳过注册 ⇒ 后续全是 404 的半死态）。
       另修：连接风暴下 accept 队列溢出（`request_queue_size` 默认 5 ⇒ 128）。
       约定与实测见 docs/delivery-reliability.md §八。
v4.11: 投递去重收口（P1）—— 泵（pump_messages）在**每次投递前**复核该条的 DB 状态，
      判据与重连剪枝 `_ws_prune_agent_queue` **同源**（「DB 里已不是 pending ⇒ 已被
      别的路径处理过，队列里这份是残留」）。关闭「补投已把该条置 `replayed`、而
      delayed-worker 的实时候选副本在剪枝**之后**才入队，被泵再发一次」的重复投递
      窗口（同一 msg_id 在 WS 上收两帧）。投递正文与补投主体逐字未改。
v4.10: 待投归属口径修正（「无痕清账」）—— 堆积归属与补投**同一口径**：一条待投 DM
      只欠**对端**（收件方），不再把发送方也算成欠方（旧子串命中 ⇒ 发送方重连永远
      清不掉、`oldest` 随时间等比增长）。补投选取改用 DM 两端精确解算（顺带修掉
      `svc:a` 误命中 `svc:a2` 的子串陷阱）。**时效归档改由巡检触发**
      （与 F5 同判据 `FLUTE_WS_REPLAY_TTL_HOURS`），收件人永不重连时 `oldest` 仍**有界**。
      握手 `connected` 帧新增 `inbound_cursor`（未确认游标，加法、不进协议指纹）；
      `/connections` 新增 `pending_oldest_age_s` / `pending_oldest_msg_id` 与 `metrics` 全局面。
v4.9: 日志规范统一 —— 前缀统一为 `[flute]` / `[flute][WARN]` / `[flute][ERROR]`
      / `[flute][debug]`；日志**事件驱动**（出错／状态变化才打），流水驱动
      （每条投递、队列长度、空闲巡检、延迟队列推送）收敛为 debug 级、**默认关**
      （`FLUTE_LOG_DEBUG=1` 可开）。约定见 docs/delivery-reliability.md §六。
      只做等价替换：投递逻辑与补投（replay）逻辑逐字未改。
v4.7: 投递语义（P1）—— 补投的**时效判断**（待投消息超 N 小时 ⇒ 不再补投、归档为
      `expired`）／**待投堆积告警**（滞留 > 30 分钟 或 条数 > 5 ⇒ 告警）。只做加法、
      逐项可摘除（开关见 FLUTE_WS_REPLAY_TTL_HOURS / FLUTE_WS_BACKLOG_*）。
      设计依据 docs/design/message-reliability.md 附录。既有补投（replay）主体逐字未改。
v4.6: 连接层可靠性（P0）—— 队列随 agent 常驻（断连不丢）／推送失败不静默（告警留痕）
      ／心跳参数可配（连接不该无故被判死）／双向健康检查（客户端自知失联 + 自动重连）。
      设计依据 docs/design/message-reliability.md 附录。逐项开关见 FLUTE_WS_* 环境变量。
v4.4: 归属校验 Ownership Gate（设计 §L1「通信 ≠ 调度」）—— 点对点消息只能送给
      本条会话的对端；不属于在办任务的一律拒绝 + 审计、不投递不回话。
      开关 FLUTE_OWNERSHIP_GATE=enforce|observe|off。
v3.0: WebSocket replaces SSE — single WS transport for all agent messages.
v2.3: A2A session control — message type field (chat/task/query/done/deliver) + 6-round limit.
v2.2: Message storm fix (self-filter + replayed marking), channel removal, sender-based bridge API.
v2.1: Dynamic join, token generation, message ACK, delivery tracking, pending replay.
v2.0: Agent directory, token auth, point-to-point messaging.
"""

import heapq
import json
import os
import queue
import re
import secrets
import select
import shutil
import socket
import sqlite3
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

    #: v4.11 连接风暴：**accept 队列长度**（`socketserver.TCPServer` 默认 5）。
    #: 多客户端**同时**建连时会溢出：内核丢掉握手的最后一步，客户端以为连接已建立
    #: 并把请求发进一个**服务端并不存在**的套接字 ⇒ 收到 RST。实测（40 线程同时
    #: 开跑、register-only、2 vCPU）：每轮 7–9 次 `ECONNRESET`，且**服务端从未
    #: 看到该请求**（无访问日志、无异常、库里无行）；把启动错开 0.05s 或降到 8 线程
    #: 即**零**失败 ⇒ 归因 = 队列长度，不是应用层。128 = 「已建立但尚未被 accept
    #: 的连接」排队上限，**不是并发上限**（并发由线程数决定）。
    request_queue_size = 128

from urllib.parse import urlparse, parse_qs, unquote
from db import (
    get_connection, init_db, DB_PATH, DB_BUSY_TIMEOUT_MS,
    get_adapter_state, list_adapter_states, begin_adapter_connection,
    record_adapter_negotiation, record_undeliverable,
    record_ownership_rejection, list_ownership_audit,
    record_convergence_audit, list_convergence_audit,
    lookup_idempotency, record_idempotency, idempotency_digest,
    mark_conversation_closed,
    record_connection_alert, list_connection_alerts,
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

# ── v5.0 身份（真源 shepherd-flow/docs/design/account-identity.md）─────────
# identity = 纯原语（uid / handle / key 的形状与哈希）；accounts = 身份四表读写。
# 传输面（连接 / 队列 / 会话 / 消息）仍以 agent_id 为键，本期只加身份层。
import accounts
import identity
import adapter_dist
import agent_progress
import approvals
import files
import im_events
import invites
import onboarding
import reactions
import unified_delivery
import unified_messages
import unified_model

try:
    SPEC = protocol_spec.get_spec()
except Exception as _spec_err:  # pragma: no cover - 缺真源即无法启动
    raise SystemExit(
        f"[flute] 无法加载协议真源 {protocol_spec.SPEC_PATH}: {_spec_err}\n"
        "       spec/protocol.yaml 是必需文件（协议唯一真源）。"
    )

# ── Delayed send queue（最小堆 + 条件变量，单 worker 线程）─────────────
# 堆元素：(send_at_ts, seq, target_type, target_id, message_json_str, dedup_key, msg_id)
#   · `seq` 让同一时刻到期的消息**先入先出**（同一收件方保序）
#   · 堆按 `send_at` 出队 ⇒ 一条 12s 档的 A2A 消息**不会拖住**紧随其后的人消息
#     （v5.2 之前是「取一条 → time.sleep(send_at-now)」单线程串行阻塞：实测
#     推延 12.27 / 12.38 / 13.03s，那点漂移就来自前一条的睡眠）
_delayed_heap: list[tuple] = []
_delayed_cv = threading.Condition()
_delayed_seq = 0
_delayed_stop = False


def _env_seconds(name: str, default: str) -> float:
    """读一个秒数环境变量（空／非法值回落 default；负数按 0）。"""
    raw = (os.environ.get(name) or "").strip() or default
    try:
        return max(0.0, float(raw))
    except ValueError:
        return max(0.0, float(default))


# 🔴 推送延迟按**方向**分档（v5.2）。
# 12 秒本来是**为 A2A 防回环**加的：两个智能体高速乒乓会烧穿 token、互相刷屏、
# 上下文互相污染。而人在等 —— 一句话等 12 秒是纯浪费（飞书同一条链路 1.7s）。
#   · 智能体 → 智能体：`FLUTE_A2A_DELAY_SECONDS`（默认 12，维持原防回环语义）
#   · 人 → 智能体：`FLUTE_H2A_DELAY_SECONDS`（默认 0）
#   · 收件方是**人**：一律人档 —— 人永远不该等这条队列（人没有 WS 设备时本来
#     就不入队，走 pending_deliveries + 前端拉取；有设备时也没必要拖）
# 废弃变量 `FLUTE_DELAY_SECONDS`：**显式**设置时同时覆盖两档（测试/回放归零用）。
# 它**不再**影响回声去重窗口 —— 那是另一件事，见 `_ECHO_WINDOW`。
#
# 关于「A2A 再按 msg_type 细化（chat 用 3s）」：**评估后不做**。`chat` 按 §6.1
# 绕过状态机（不进轮次计数、没有 feedback 上限），也就是说两个智能体之间的
# chat 乒乓**没有任何次数闸门**，12 秒窗口就是唯一的刹车。给它开快档等于把
# 「上下文互相污染 + token 烧穿」的口子重新打开，收益（纯 FYI 快 9 秒）远小于
# 风险。真要调配额，改 `FLUTE_A2A_DELAY_SECONDS` 一个数即可，不必加类型分档。
_LEGACY_DELAY = (os.environ.get("FLUTE_DELAY_SECONDS") or "").strip()
_A2A_DELAY_SECONDS = _env_seconds("FLUTE_A2A_DELAY_SECONDS", _LEGACY_DELAY or "12")
_H2A_DELAY_SECONDS = _env_seconds("FLUTE_H2A_DELAY_SECONDS", _LEGACY_DELAY or "0")

# 自回声去重窗口（秒）：**只给** `_check_echo` / `dedup_key` 用（同发送方 +
# 内容前 80 字）。v5.2 之前它与推送延迟共用一个常量，于是「把延迟调小」等于
# 顺手把防回环层摘掉；现在彻底解耦 —— 延迟按档调，窗口该多大还是多大（默认 12）。
_ECHO_WINDOW = _env_seconds("FLUTE_ECHO_WINDOW", "12")

# Echo dedup: (sender, content_prefix) → last seen timestamp
_dedup_window: dict[tuple[str, str], float] = {}
_dedup_lock = threading.Lock()

# msg_id 级幂等（v5.2）：(target_id, msg_id) → 推送时刻。
# 同一收件方的同一条消息只进一次投递队列 —— 内容窗口可以调小甚至归零，
# 「同一条消息被推两遍」这种回环靠它兜底，不再依赖 12 秒的时间窗。
_delivered_ids: dict[tuple[str, str], float] = {}
_delivered_lock = threading.Lock()
_DELIVERED_MAX = 4000

ADMIN_TOKEN = None  # set on startup


def _delayed_worker() -> None:
    """Background thread: 按 send_at 顺序出堆并推送（不阻塞无关收件方）。"""
    global _dedup_window, _delivered_ids
    while True:
        with _delayed_cv:
            while True:
                if _delayed_stop:
                    return
                if not _delayed_heap:
                    _delayed_cv.wait()
                    continue
                remaining = _delayed_heap[0][0] - time.time()
                if remaining > 0:
                    # 有新消息入堆会 notify ⇒ 醒来重算「最近到期」
                    _delayed_cv.wait(remaining)
                    continue
                item = heapq.heappop(_delayed_heap)
                break

        _send_at, _seqno, target_type, target_id, msg_json, dedup_key, msg_id = item
        now = time.time()

        # 内容层回声去重（只对显式给了 dedup_key 的调用方生效；DM 入站不给）
        if dedup_key:
            with _dedup_lock:
                last = _dedup_window.get(dedup_key, 0)
                if now - last < _ECHO_WINDOW:
                    continue  # duplicate echo, skip
                _dedup_window[dedup_key] = now
            # Clean old entries periodically
            if len(_dedup_window) > 500:
                cutoff = now - max(_ECHO_WINDOW, 1.0) * 2
                _dedup_window = {k: v for k, v in _dedup_window.items() if v > cutoff}

        # msg_id 级幂等：同一收件方的同一条消息只推一次
        if msg_id:
            idem_key = (target_id, msg_id)
            with _delivered_lock:
                if idem_key in _delivered_ids:
                    _flute_debug(f"[flute][debug] delayed_worker: duplicate "
                                 f"msg_id={msg_id} target={target_id} — skipped")
                    continue
                _delivered_ids[idem_key] = now
                if len(_delivered_ids) > _DELIVERED_MAX:
                    cutoff = now - max(_ECHO_WINDOW, 60.0) * 2
                    _delivered_ids = {k: v for k, v in _delivered_ids.items() if v > cutoff}

        # v3.0: Push to WebSocket connections
        # v4.9 日志规范：本行是**流水驱动**（每条消息都打）⇒ 收敛到 debug 级，
        #   默认不输出（FLUTE_LOG_DEBUG=1 可开）。投递失败不靠这行留痕 ——
        #   `_ws_notify_agent` 侧有 ERROR 级告警 + 审计落库（F2），比这行更靠得住。
        if target_type == "agent" and _FLUTE_LOG_DEBUG:
            _flute_debug(f"[flute][debug] delayed_worker: pushing to {target_id} "
                         f"msg_id={msg_id or '?'}")
        _ws_notify_agent(target_id, msg_json)


_worker_thread = threading.Thread(target=_delayed_worker, daemon=False, name="flute-delay")
_worker_thread.start()


def _shutdown_delayed_worker() -> None:
    """Signal the delayed worker to stop and wait for it."""
    global _delayed_stop
    with _delayed_cv:
        _delayed_stop = True
        _delayed_cv.notify_all()
    _worker_thread.join(timeout=10)


def _generate_token(prefix: str = "flute_") -> str:
    """Generate a random flute token."""
    return prefix + secrets.token_hex(16)


def _invite_codes() -> set[str]:
    """注册邀请码（真源 §六「平台管理员或邀请码」的邀请码通道）。

    两处来源，都读得到就用，都没有 ⇒ 该通道关闭（只认 admin token）：
      · 环境变量 `FLUTE_INVITE_CODE`（逗号分隔，便于一次性发多个）
      · 仓库根 `.invite_code`（一行一个，`#` 开头为注释；部署时 0600）

    🔴 邀请码只**允许**注册，不等于管理员：它能建新账号，但不能指定 agent_id
    （那等于可以冒充任何存量身份）。
    """
    codes = {
        c.strip()
        for c in (os.environ.get("FLUTE_INVITE_CODE") or "").split(",")
        if c.strip()
    }
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".invite_code")
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#"):
                    codes.add(line)
    except OSError:
        pass
    return codes


def consume_invite(code: str, used_by_uid: str = "") -> bool:
    """统一邀请码消费口（issue #14）：三个注册调用点都走这里。

    判据顺序：
      1. **静态码**（`FLUTE_INVITE_CODE` / `.invite_code`）⇒ 直接放行，**不消费**
         （保持今天的行为：可重复使用）。
      2. **一次性邀请**（`invites` 表）⇒ `invites.consume_invite()` 的原子 UPDATE，
         只有刚好改到 1 行才算成功（并发两次只有一次成功）。

    失败（过期 / 已撤销 / 已使用 / 不存在）一律返回 False，不区分原因、不回显码。
    """
    code = str(code or "").strip()
    if not code:
        return False
    static_codes = _invite_codes()
    if static_codes and any(secrets.compare_digest(code, static) for static in static_codes):
        return True
    return invites.consume_invite(code, used_by_uid=used_by_uid)


def verify_agent_token(token: str) -> dict | None:
    """Verify a credential and return agent info dict, or None.

    三类凭据（按身份强度排序，先新后旧）：
      1. `agent_keys` 里的 **v5.0 agent_key**（只存哈希）⇒ 账号目录拿 uid/handle
      2. `flute_agents.flute_token` —— 存量直接注册的凭据
      3. `flute_tokens.token` —— 动态加入令牌
    返回体统一带 `uid`（新凭据必有；老凭据按别名表反查，查不到留空）。
    """
    if not token:
        return None
    # 1) 新一代 agent_key：哈希查表，明文不落库
    account = accounts.account_for_key(token)
    if account:
        return {
            "agent_id": account["agent_id"] or account["uid"],
            "uid": account["uid"],
            "handle": account["handle"],
            "display_name": account["display_name"],
            "framework": account.get("framework") or "",
            "kind": account.get("kind") or "agent",
            "credential": "agent_key",
        }
    conn = get_connection()
    # 2) 存量 flute_agents 凭据
    row = conn.execute(
        "SELECT agent_id, display_name, framework FROM flute_agents WHERE flute_token = ?",
        (token,)
    ).fetchone()
    if row:
        conn.close()
        info = dict(row)
        info["uid"] = accounts.uid_for_agent_id(info["agent_id"]) or ""
        info["credential"] = "legacy_flute_token"
        account = accounts.get_by_uid(info["uid"]) if info["uid"] else None
        info["handle"] = (account or {}).get("handle", "")
        return info
    # 3) 动态加入令牌（token 一次性，用后即焚）
    row = conn.execute(
        "SELECT agent_id, display_name FROM flute_tokens WHERE token = ?",
        (token,)
    ).fetchone()
    conn.close()
    if row:
        info = dict(row)
        info["uid"] = accounts.uid_for_agent_id(info["agent_id"]) or ""
        info["credential"] = "dynamic_token"
        return info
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
    """Check if a message is an echo (same sender + content prefix within echo window).
    Returns True if echo (should be dropped), False if new (should be stored).
    Side effect: updates _dedup_window on non-echo.

    v5.2：窗口是 `FLUTE_ECHO_WINDOW`（默认 12s），**不再复用推送延迟** ——
    延迟按方向分档后，内容层去重必须有自己的窗口才不会被「把延迟调小」顺手摘掉。
    """
    global _dedup_window
    if not sender or not content:
        return False
    dedup_key = (sender, content[:80])
    now = time.time()
    with _dedup_lock:
        last = _dedup_window.get(dedup_key, 0)
        if now - last < _ECHO_WINDOW:
            return True  # echo
        _dedup_window[dedup_key] = now
    # Clean old entries periodically
    if len(_dedup_window) > 500:
        cutoff = now - max(_ECHO_WINDOW, 1.0) * 2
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


def _identity_kind(ident: str, conn=None) -> str:
    """uid / agent_id ⇒ `accounts.kind`（`agent` / `human` / ""）。

    只做身份判断，不改传输键：先按 uid 精确查 `accounts`；查不到再用
    agent_id → uid 的别名映射再查一次；仍查不到但它在 `flute_agents` / 别名表里
    有登记 ⇒ 存量智能体（v5.0 之前的 agent 没有 accounts 行）。都没有 ⇒ 空串，
    调用方按「人」处理（更快，且人档没有回环风险）。
    """
    value = (ident or "").strip()
    if not value:
        return ""
    own = False
    if conn is None:
        conn = get_connection()
        own = True
    try:
        uids = [value]
        try:
            alias_uid = accounts.uid_for_agent_id(value)
        except Exception:                       # pragma: no cover - 映射缺失
            alias_uid = None
        if alias_uid and alias_uid != value:
            uids.append(alias_uid)
        for uid in uids:
            row = conn.execute("SELECT kind FROM accounts WHERE uid = ?", (uid,)).fetchone()
            if row is not None and row[0]:
                return str(row[0]).strip().lower()
        return "agent" if accounts.agent_id_for_uid(value) else ""
    except Exception:                           # pragma: no cover - 查库失败按人档
        return ""
    finally:
        if own:
            conn.close()


def _ws_frame_json(conn, row, *, uid: str = "", replayed: bool = False,
                   extra: "dict | None" = None) -> str:
    """一条消息 → WS 帧文本（**唯一形状来源**：`unified_messages.ws_message_frame`）。

    WS 面不再把裸 DB 行发上线（#11）：
      * 形状 = `message_payload()`（与 HTTP 面同一份）
      * 只多 `replayed`（仅补发）与**显式废弃别名**
      * `conversation_id` 是统一会话号 `cv_…`；legacy `conv-…` 走
        `legacy_conversation_id`
    契约：docs/ws-message-frames.md。
    """
    frame = unified_messages.ws_message_frame(
        conn, row, uid=uid, replayed=replayed, extra=extra)
    return json.dumps(frame, ensure_ascii=False)


def _delivery_delay(message: dict, target: str) -> float:
    """这条推送该等多久 —— 按**方向**分档（v5.2，见 `_A2A/_H2A_DELAY_SECONDS`）。

    判据看**发送方是谁**：人是人档（人在等），智能体是 A2A 档（防高速乒乓）。
    另加一条兜底：**收件方是人 ⇒ 一律人档** —— 人永远不该等这条队列
    （智能体 → 人 本来就不走这里；万一入了队，也不该让网页端多等 12 秒）。

    收件方身份查不到（既不是在册人、也不是在册智能体）时，只要发送方是智能体
    就按 A2A 档 —— 不确定就维持 12 秒不动，宁慢不乱。
    """
    target_kind = _identity_kind(target)
    if target_kind == "human":
        return _H2A_DELAY_SECONDS
    sender_kind = str(message.get("sender_kind") or "").strip().lower()
    if sender_kind == "human":
        return _H2A_DELAY_SECONDS
    sender_is_agent = sender_kind == "agent" or (
        _identity_kind(str(message.get("sender_uid") or "")) == "agent"
        or _identity_kind(str(message.get("sender") or "")) == "agent")
    return _A2A_DELAY_SECONDS if sender_is_agent else _H2A_DELAY_SECONDS


def _enqueue_delayed(agent_id: str, message: dict):
    """把一条消息放进推送队列；**什么时候推**由方向档位决定（`_delivery_delay`）。

    `dedup_key` 恒为 None —— DM 消息在入站口已经过 `_check_echo`。给 dedup_key
    会让 worker 把它当自重复丢掉（入站写窗口在 T=0，worker 在 T≈0.001 读回，
    必然落在窗口内 ⇒ `continue`）。内容层去重留在入站口，投递层只认 `msg_id`。
    """
    global _delayed_seq
    msg_json = json.dumps(message, ensure_ascii=False)
    send_at = time.time() + _delivery_delay(message, agent_id)
    with _delayed_cv:
        _delayed_seq += 1
        heapq.heappush(_delayed_heap, (
            send_at,
            _delayed_seq,
            "agent",
            agent_id,
            msg_json,
            None,  # dedup_key — intentionally None (see docstring)
            str(message.get("id") or ""),
        ))
        _delayed_cv.notify()


def _notify_participant(recipient_uid: str, message: dict) -> bool:
    """把一条消息推给**一个收件方账号**（人 / 智能体同一套口径）。

    传输键：智能体 ⇒ 它的 `agent_id`（老适配器队列口径不变）；人 ⇒ 它的 `uid`。

    🔴 人**一台 WS 设备都没有**时（网页端只做 HTTP 拉取）**不静默返回**：
    消息已经在 `pending_deliveries` 里排队（落库即入队），这里补一条
    `no_connection` 审计告警，让「静默积压」变成可对账事件 —— 加这条之前，
    发给人类账号的每一条消息都既不投递也不告警，队列一路涨到过期。

    返回是否真的进了设备队列（人没设备时 False，但消息仍在持久队列里）。
    """
    uid = (recipient_uid or "").strip()
    if not uid:
        return False
    agent_id = accounts.agent_id_for_uid(uid)
    key = agent_id or uid
    if not agent_id and not _ws_known_devices(uid):
        first = _ws_outage_first_line(uid)
        _ws_alert("no_connection", uid, msg_id=message.get("id"),
                  detail="human target has no WS device — message retained as "
                         "pending (delivered on next HTTP pull / WS reconnect)",
                  muted=not first)
        return False
    _enqueue_delayed(key, dict(message))
    return True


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
        # 3/4 段 dm ⇒ 人 ↔ 智能体（键里 uid 与 agent_id 可能混着）：都解析成 uid 再找对端
        peers = unified_model.dm_peer_ids(channel_id)
        if peers:
            sender_uid = str(message.get("sender_uid") or "").strip()
            resolved = list(peers)
            try:
                _c = get_connection()
                try:
                    if not sender_uid:
                        sender_uid = _uid_of(_c, str(message.get("sender") or ""))
                    resolved = [(_uid_of(_c, p) or p) for p in peers]
                finally:
                    _c.close()
            except Exception:                      # pragma: no cover - 查库失败按原样比
                pass
            targets = [r for r in resolved if r and r != sender_uid]
            if len(targets) == 1:
                _notify_participant(targets[0], message)
            else:
                # 解不出唯一对端 ⇒ 不猜（猜错就是投给无关的人），但必须留痕
                _ws_log(f"[flute][WARN] _notify_channel: cannot resolve recipient "
                        f"for {channel_id} (sender={sender_uid or message.get('sender')!r}, "
                        f"peers={resolved})")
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


def conversation_receipt(row, *, msg_type: str = "", conversation_id: str = "",
                         msg_id: str = "") -> dict:
    """会话回执 —— 让发送方**一次就选对类型**，不必试探。

    「被拒 / 改道 / 重发」的浪费，根子是发送方看不到会话状态、只能猜。
    回执把状态机**摊开给发送方看**：当前状态、下一步允许什么、是否已关闭。

    v4.6 投递归属（加法字段，真源 `delivery_ownership.receipt_fields`）：

    * ``msg_id``   —— 发送方幂等键**原样回带**：发送方据此对账（这条回执对应
      我哪一次投递）并判定「该不该重投」（同一收尾重投必须复用同一个键）
    * ``awaiting`` —— 会话是否在**等对端 reply**：由真源转移表派生
      （``feedback`` 之后只允许 ``reply``）—— 提问方据此知道回合该挂起多久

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
        # ── v4.6 加法字段（既有键一个不动）─────────────────────────
        "msg_id": msg_id or "",
        "awaiting": SPEC.is_awaiting_reply(last_type),
    }


def terminal_check(conn, *, msg_type: str, conversation_id: str,
                   msg_id: str = "") -> tuple:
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
            conversation_receipt(row, msg_id=msg_id))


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
    _ws_out(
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


#: v4.12 写语句的**应用层**重试上界。SQLite 自身已按 `busy_timeout` 排队（见
#: `db._connect()`）；本层只兜「排队窗口内反复撞锁」的极端情形。判据两条：
#:   · **有界** —— 固定次数，绝不放宽成循环重试；
#:   · **可观测** —— 每次重试打一行 `[flute][WARN]`，用尽则回 503（不静默）。
#: 注意：这是**产品侧**的重试。**不允许**用「测试驱动的重试」把写冲突遮掉 ——
#: 那样只会让并发写冲突在 CI 上隐形（见 tests/test_write_conflict_reliability.py）。
_DB_WRITE_RETRY_ATTEMPTS = 2


class FluteHandler(BaseHTTPRequestHandler):
    """HTTP request handler for Flute Post API."""

    def log_message(self, format, *args):
        """Quiet logging — only errors."""
        if args[1] != "200":
            _ws_out(f"[flute] {self.client_address[0]} - {format % args}")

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

    def _send_bytes(self, data: bytes, content_type: str, status=200):
        """原样发一段字节（适配器分发用：源码文件按 `text/plain` 直出，便于 `curl` 核对）。"""
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_no_content(self):
        """204：**成功且无事可报**（如 A2A 会话的进度上报被门禁挡下）。

        用 204 而不是 200+空对象，是为了让适配器一眼分清「写了」与「按规矩
        没写」—— 两者都不该被当成失败，也都不该触发重试。
        """
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", "0")
        self.end_headers()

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

    # ── v5.0 身份：请求方是谁（单一出口）──────────────────────────
    def _bearer_token(self) -> str:
        """`Authorization: Bearer *** ⇒ token（无则空串）。"""
        return self.headers.get("Authorization", "").replace("Bearer ", "").strip()

    # ── 一次性邀请签发凭据（issue #14）────────────────────────────
    def _invite_issuer_token(self) -> str:
        """`FLUTE_INVITE_ISSUER_TOKEN`：只允许调用 `/api/v1/invites*`。"""
        return (os.environ.get("FLUTE_INVITE_ISSUER_TOKEN") or "").strip()

    def _is_invite_issuer_token(self, token: str) -> bool:
        """该 token 是不是签发凭据？（未配置 / 配成 admin token 均不算）"""
        issuer = self._invite_issuer_token()
        token = str(token or "").strip()
        if not issuer or not token:
            return False
        if ADMIN_TOKEN and (issuer == ADMIN_TOKEN or token == ADMIN_TOKEN):
            # 禁止用 admin token 代签：配置冲突时 invite 路由保持关闭
            return False
        return secrets.compare_digest(token, issuer)

    def _is_invite_issuer_request(self) -> bool:
        return self._is_invite_issuer_token(self._bearer_token())

    def _invite_route_authorized(self) -> bool:
        """邀请管理路由（`/api/v1/invites*`）的唯一准入：专用签发凭据。

        未配置 `FLUTE_INVITE_ISSUER_TOKEN` ⇒ 关闭（403）；admin token 不算数。
        """
        return self._is_invite_issuer_token(self._bearer_token())

    @staticmethod
    def _is_invite_route_path(parts) -> bool:
        return (len(parts) >= 3 and parts[0] == "api" and parts[1] == "v1"
                and parts[2] == "invites")

    def _invite_candidates(self, body) -> list[str]:
        """一次请求里可能携带邀请码的位置：body.invite 优先，其次 Bearer。"""
        candidates: list[str] = []
        invite = str((body or {}).get("invite") or "").strip()
        if invite:
            candidates.append(invite)
        token = self._bearer_token()
        if token and not self._is_invite_issuer_token(token) and token not in candidates:
            candidates.append(token)
        return candidates

    def _consume_operator_invite(self, body, *, used_by_uid: str) -> bool:
        """尝试用请求里的邀请码（静态或一次性）完成一次授权。

        静态码不消费（兼容）；一次性邀请由 `consume_invite()` 原子消费。
        失败返回 False，调用方一律 403。
        """
        for code in self._invite_candidates(body):
            if consume_invite(code, used_by_uid=used_by_uid):
                return True
        return False

    def _is_loopback(self) -> bool:
        """本机回环？—— 无凭据兼容路径的**唯一**准入判据（真源 §七.2）。

        反向代理会改写 `client_address`：nginx 后面所有请求都长成 127.0.0.1，
        直接信它就等于把公网当本机（门口没锁）。代理同时会注入
        `X-Real-IP` / `X-Forwarded-For`（客户端自带的同名字段被 nginx 覆盖），
        因此：**源地址是回环、且没有任何代理头**，才算「真的在本机直连」。

        直连 `127.0.0.1:8765` 的调用不带这些头 ⇒ 兼容路径照旧；
        经代理来的请求一定带头 ⇒ 必须带凭据。

        显式携带 invite 签发凭据的请求**不算**回环免凭据调用：它只允许走
        `/api/v1/invites*`，不得借回环兜底落到别的管理/写入路由。
        """
        if self._is_invite_issuer_request():
            return False
        if self.client_address[0] not in ("127.0.0.1", "::1", "localhost"):
            return False
        headers = getattr(self, "headers", None)
        if headers is None:
            return True
        for name in ("X-Real-IP", "X-Forwarded-For", "Forwarded"):
            value = headers.get(name)
            if value and value.strip():
                return False
        return True

    def _principal(self) -> dict:
        """解析请求方身份。返回：

        `{kind: "agent"|"admin"|"none"|"invalid", uid, agent_id, handle, ...}`

        判据顺序（有凭据就只认凭据，**不看 body 里的 sender**）：
          1. admin token ⇒ `admin`（平台运营身份，不是某个智能体）
          2. agent_key / 存量 flute_token / 动态令牌 ⇒ `agent`
          3. 没凭据 ⇒ `none`（调用方再按「是否回环」决定放行还是 401）
          4. 有凭据但查不到 ⇒ `invalid`
        """
        token = self._bearer_token()
        if not token:
            return {"kind": "none"}
        if token == ADMIN_TOKEN:
            return {"kind": "admin", "via": "admin_token"}
        if self._is_invite_issuer_token(token):
            # 签发凭据只用于 /api/v1/invites*；不是 admin、不是 agent。
            return {"kind": "invite_issuer", "via": "invite_issuer_token"}
        agent = verify_agent_token(token)
        if agent:
            return {
                "kind": "app" if (agent.get("kind") == "app") else "agent",
                "uid": agent.get("uid") or "",
                "agent_id": agent.get("agent_id") or "",
                "handle": agent.get("handle") or "",
                "display_name": agent.get("display_name") or "",
                "via": agent.get("credential") or "token",
            }
        # 人的凭据（design §2：内核签发的 device_key，只存哈希、可吊销、有有效期）。
        # 只认 cred_type='device_key'：agent 侧判据顺序一个字不动。
        device = unified_messages.account_for_credential(token)
        if device:
            return {
                "kind": device["kind"],          # human（或把 device_key 发给 agent）
                "uid": device["uid"],
                "agent_id": accounts.agent_id_for_uid(device["uid"]) or "",
                "handle": device["handle"],
                "display_name": device["display_name"],
                "via": "device_key",
            }
        return {"kind": "invalid"}

    def _reader_ok(self) -> bool:
        """读接口的准入：有有效凭据，或真正的本机直连（非代理）。

        目录类接口（agents / channels 列表）以前是无鉴权的：公网任何人都能
        枚举有哪些智能体、哪些频道。这条判据把它们收回来 —— 凭据或回环，二者其一。
        """
        kind = self._principal().get("kind")
        if kind in ("admin", "agent", "human", "app"):
            return True
        return self._is_loopback()

    # ── v4.12 请求边界：未预期异常不再表现为「连接被拔」─────────────
    def _guard(self, handler, *args):
        """请求边界（do_POST / do_GET / do_DELETE 共用）。

        判据：**调用方拿到的永远是「一个响应」**，而不是被拔掉的连接 ——
        `socketserver` 一旦看到异常逃出 `do_*`，就直接关连接，调用方只看到
        `ConnectionResetError`，**无从判断这次写到底落库没有**。
          · 写冲突（sqlite `OperationalError`）⇒ **503**（可判读、可重试）＋ 留痕
          · 其它未预期异常 ⇒ **500**（JSON）＋ 一行 ERROR（含栈）—— 至少能判读
        """
        try:
            return handler(*args)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op=getattr(handler, "__name__", "?"))
        except Exception as exc:  # noqa: BLE001 - 边界兜底：这里就是要接住一切
            return self._unexpected_failure(exc, op=getattr(handler, "__name__", "?"))

    def _db_write_conflict(self, exc, *, op: str, agent_id: str = "") -> None:
        """写锁排队超时 ⇒ **503 ＋ `code=db_busy` ＋ `retryable`** ＋ 留痕。

        🔴 **判据：503 ⇔ 本次写未落库。** 调用方据此才敢（有界地）重试而不担心
        重复落库 —— 这是「发送方拿得到落库结果」这条承诺的可判读形态。
        留痕分两级：
          · **必然**：一行 `[flute][ERROR] db write conflict: …`（日志出口不依赖 DB）
          · **尽力而为**：一条 `flute_connection_alerts(event='write_conflict')` ——
            它本身也是一次写，冲突仍在持续时就写不进去（那时日志是唯一留痕）。
        审计写在**响应之后**：不让「记账」拖住「结果」的交付。
        """
        detail = f"{type(exc).__name__}: {exc}"
        _ws_log(f"[flute][ERROR] db write conflict: op={op} "
                f"busy_timeout={DB_BUSY_TIMEOUT_MS}ms {detail}")
        try:
            self._send_json({
                "error": "database busy",
                "code": "db_busy",
                "retryable": True,
                "operation": op,
                "detail": detail,
            }, 503)
        except Exception:  # pragma: no cover - 客户端已断开时不再二次抛
            return
        try:
            record_connection_alert(event="write_conflict", agent_id=agent_id,
                                    detail=f"{op} | {detail}"[:500], level="ERROR")
        except Exception:  # pragma: no cover - 告警落库失败不得影响已交付的响应
            pass

    def _unexpected_failure(self, exc, *, op: str) -> None:
        """未预期异常 ⇒ **500（JSON）＋ 一行 ERROR（含栈）**。

        与「连接被拔」的差别是**可判读**：调用方拿到状态码与一句原因，栈进日志。
        这不是放宽判据 —— 这些异常原来同样是失败，只是失败得**没有形状**。
        """
        import traceback
        for line in (f"[flute][ERROR] unhandled error in {op}: "
                     f"{type(exc).__name__}: {exc}",
                     *traceback.format_exc().splitlines()):
            _ws_log(line)
        try:
            self._send_json({
                "error": "internal error",
                "code": "internal_error",
                "operation": op,
                "detail": f"{type(exc).__name__}: {exc}",
            }, 500)
        except Exception:  # pragma: no cover - 客户端已断开时不再二次抛
            pass

    # ── CORS preflight ──
    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.end_headers()

    # ── GET dispatcher ──
    def do_GET(self):
        return self._guard(self._do_get)

    def _do_get(self):
        path_parts, qs = self._parse_path()

        # 签发凭据只用于 /api/v1/invites*；出现在其它路由一律 403
        if self._is_invite_issuer_request() and not self._is_invite_route_path(path_parts):
            return self._send_error(
                403, "invite issuer credential is only valid on /api/v1/invites*")

        # Root: 不对外提供说明页（产品入口在 chat 域名的登录态网页里）。
        # 仅保留一个最小的 404，避免公网出现无鉴权页面。
        if self.path == "/" or self.path == "":
            return self._send_json({"error": "not_found"}, status=404)

        # 适配器分发（adapters/<name>/<version>/）—— 只读、无凭据。
        # 分发对象是我们自己的适配器代码，不含任何实例标识（endpoint / agent_id / token
        # 都在对端的 profile 配置里）⇒ 不需要凭据；准入判据是**清单白名单**，不是路径拼接。
        # 必须排在静态文件之前：两者都是根路径下的多段路径。
        if path_parts and path_parts[0] == "adapters":
            return self._handle_adapters_get(path_parts[1:])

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

    def _handle_adapters_get(self, parts):
        """`GET /adapters/index.json` · `GET /adapters/<name>/<version>/<file>`

        版本清单与文件名单都由 `adapter_dist` 现算（真源 = 各版本目录里的
        `manifest.json`，仓库里不留第二份静态清单）。白名单之外的任何名字 ——
        包括 `../../server.py` 这类穿越尝试 —— 一律 404：**不做路径拼接**，
        所以「读到版本目录之外的文件」在结构上就不可能发生。
        """
        try:
            if parts == ["index.json"]:
                return self._send_json(adapter_dist.index())
            if len(parts) == 3:
                data, content_type = adapter_dist.read_file(parts[0], parts[1], parts[2])
                return self._send_bytes(data, content_type)
            raise adapter_dist.AdapterNotFound("not found")
        except adapter_dist.AdapterError as exc:
            # 404 是常态（探测/未发布版本），不留日志噪音；只有「磁盘清单坏了」(500) 才留痕
            if exc.status >= 500:
                _ws_log(f"[flute][ERROR] adapters: {exc}")
            return self._send_error(exc.status, str(exc))

    def _handle_api_get(self, parts, qs):
        """Route API GET requests."""
        if not parts:
            return self._send_json({
                "name": "牧笛 · Flute Post",
                "version": "3.0.0",
                "endpoints": ["/api/v1/channels", "/api/v1/agents", "/ws (WebSocket)", "/api/v1/messages/to"],
            })

        if parts[0] == "v1":
            if len(parts) == 1:
                return self._send_json({
                    "name": "牧笛 · Flute Post",
                    "version": "3.0.0",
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

        # ── 统一收发（P1，design §9）──────────────────────────────
        # GET /api/v1/me —— 当前账号（uid/handle/kind/display_name）
        if parts[0] == "me" and len(parts) == 1:
            return self._get_me()
        # ── 附件（设计 §4.3）：GET /api/v1/files/{file_id} —— 鉴权流式下载
        # 必须登录；未被消息引用的只有上传者可下，已引用的会话参与者可下；无权 403。
        if parts[0] == "files" and len(parts) == 2:
            return self._get_file(parts[1])
        # GET /api/v1/conversations            —— 我的会话（last_message_at 倒序）
        # GET /api/v1/conversations/{id}       —— 单条会话（非参与者 404）
        # GET /api/v1/conversations/{id}/messages?after_seq=&limit=   —— 补新（升序）
        # GET /api/v1/conversations/{id}/messages?before_seq=&limit=  —— 翻旧（升序，has_more=还有更旧）
        # GET /api/v1/conversations/{id}/events?after_id=&limit=   —— 事件账本增量读
        # GET /api/v1/conversations/{id}/stream?after_id=          —— 事件流（SSE）
        if parts[0] == "conversations":
            if len(parts) == 1:
                return self._list_my_conversations(qs)
            if len(parts) == 2:
                return self._get_my_conversation(parts[1])
            if len(parts) == 3 and parts[2] == "messages":
                return self._get_conversation_messages(parts[1], qs)
            if len(parts) == 3 and parts[2] == "events":
                return self._get_conversation_events(parts[1], qs)
            if len(parts) == 3 and parts[2] == "approvals":
                return self._list_conversation_approvals(parts[1], qs)
            if len(parts) == 3 and parts[2] == "stream":
                return self._stream_conversation_events(parts[1], qs)

        # /api/v1/messages/sender/:agent_id  (v2.2: query messages by sender for bridge)
        if parts[0] == "messages" and len(parts) >= 3 and parts[1] == "sender":
            return self._get_messages_by_sender(parts[2], qs)

        # ── 接入自述（机器读得到、照着配）─────────────────────────────
        # GET /api/v1/health      —— 存活探针：进程在 + 库可读（ok=false ⇒ 503）
        # GET /api/v1/onboarding  —— 协议版本 / 端点 / 适配器 / 环境变量 / 自检项
        # 两者都**只读、无凭据**：接入前还没有任何 token，拿不到它就没法照着配。
        if parts[0] == "health" and len(parts) == 1:
            return self._health()

        if parts[0] == "onboarding" and len(parts) == 1:
            return self._onboarding()

        # /api/v1/protocol  (v4.4: 协议真源 / 指纹 / MCP schema)
        if parts[0] == "protocol":
            return self._get_protocol()

        # /api/v1/diagnose?adapter=<name>&version=<v>  (v4.4: 差异清单 + 修复项)
        if parts[0] == "diagnose":
            return self._diagnose(qs)

        # /api/v1/connections  (v4.6: 连接层健康 —— 连接状态 / 常驻队列深度 / 待投数 / 告警)
        if parts[0] == "connections":
            return self._connection_health(qs)

        # /api/v1/ownership/audit?limit=&code=  (v4.4: 归属校验拒绝记录)
        if parts[0] == "ownership" and len(parts) >= 2 and parts[1] == "audit":
            return self._ownership_audit(qs)

        # /api/v1/convergence/audit?limit=&code=  (v4.5: 会话收敛审计)
        if parts[0] == "convergence" and len(parts) >= 2 and parts[1] == "audit":
            return self._convergence_audit(qs)

        # ── 一次性注册邀请（issue #14）──
        # GET /api/v1/invites?for_uid=  —— 邀请元数据列表（绝不含明文 / 哈希）
        if parts[0] == "invites" and len(parts) == 1:
            return self._list_invites(qs)

        # ── B1 人类客户端：账号目录（只读）──────────────────────────────
        # GET /api/v1/accounts?kind=&status=          —— 账号目录（人 / agent 同表）
        # GET /api/v1/accounts/{uid|handle}           —— 单个账号
        # GET /api/v1/accounts/{uid}/device-keys      —— 该账号的凭据清单（无明文）
        if parts[0] == "accounts":
            if len(parts) == 1:
                return self._list_accounts(qs)
            if len(parts) == 2:
                return self._get_account(parts[1])
            if len(parts) == 3 and parts[2] == "device-keys":
                return self._list_device_keys(parts[1])

        # /api/v1/agents  or  /api/v1/agents?name=xxx  or  ?handle=xxx
        # 目录不对外公开：无凭据的公网请求一律 401（回环直连仍放行，供本机运维与网页进程用）
        if parts[0] == "agents":
            if len(parts) == 1:
                if not self._reader_ok():
                    return self._send_error(401, "需要凭据（智能体目录不对外公开）")
                return self._list_agents(qs)
            # v5.0: /api/v1/agents/{uid}（也接受 handle / 历史 agent_id 作为路径值）
            if len(parts) == 2:
                if not self._reader_ok():
                    return self._send_error(401, "需要凭据（智能体目录不对外公开）")
                return self._get_agent(parts[1])

        # /api/v1/channels
        if parts[0] == "channels":
            if len(parts) == 1:
                if not self._reader_ok():
                    return self._send_error(401, "需要凭据（频道列表不对外公开）")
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
        return self._guard(self._do_post)

    def _do_post(self):
        path_parts, qs = self._parse_path()

        # 签发凭据只用于 /api/v1/invites*；出现在其它路由一律 403
        if self._is_invite_issuer_request() and not self._is_invite_route_path(path_parts):
            return self._send_error(
                403, "invite issuer credential is only valid on /api/v1/invites*")

        if len(path_parts) >= 2 and path_parts[0] == "api" and path_parts[1] == "v1":
            return self._handle_v1_post(path_parts[2:], qs)

        self._send_error(404, "Not found")

    def _handle_v1_post(self, parts, qs):
        # POST /api/v1/files —— multipart 上传（附件能力 §4.2）。
        # 🔴 必须**排在 `_read_body()` 之前**：上传体是 multipart，`_read_body()` 的
        #    `json.loads` 会把它当坏 JSON 拒掉（文件根本进不来），而且它按
        #    `Content-Length` 整读进内存的假设在这里也不成立（25MB 的上传要自己判长度）。
        if parts and parts[0] == "files" and len(parts) == 1:
            return self._post_file_upload()
        body = self._read_body()

        # POST /api/v1/invites —— 签发一次性注册邀请（issue #14）
        if parts[0] == "invites" and len(parts) == 1:
            return self._post_invite(body)

        # /api/v1/tokens/generate  (v2.1: generate token for dynamic join)
        if parts[0] == "tokens" and len(parts) >= 2 and parts[1] == "generate":
            return self._generate_agent_token(body)

        # /api/v1/agents/self/keys  (v5.0: 轮换凭据，旧 key 立即失效)
        if parts[0] == "agents" and len(parts) == 3 and parts[1] == "self" and parts[2] == "keys":
            return self._rotate_self_key()

        # /api/v1/agents/self/handle  (v5.0: 改名，冷却 30 天)
        if parts[0] == "agents" and len(parts) == 3 and parts[1] == "self" and parts[2] == "handle":
            return self._rename_self_handle(body)

        # ── B1 人类客户端：账号注册 / 人类凭据（device_key）───────────────
        # POST /api/v1/accounts                     —— kind=agent|human（统一注册口）
        # POST /api/v1/accounts/{uid}/device-keys   —— 签一枚人类凭据（明文只回一次）
        if parts[0] == "accounts":
            if len(parts) == 1:
                return self._register_accounts(body)
            if len(parts) == 3 and parts[2] == "device-keys":
                return self._issue_device_key(parts[1], body)

        # /api/v1/agents  (register)
        if parts[0] == "agents" and len(parts) == 1:
            return self._register_agent(body)

        # /api/v1/relations  (v5.0: 建主子关系 —— 只有 parent 凭据能建)
        if parts[0] == "relations" and len(parts) == 1:
            return self._create_relation(body)

        # ── 统一收发（P1，design §9）：人 / agent 同一个发送口 ──────────
        # POST /api/v1/messages                     —— 统一发送（201 首投 / 200 重复）
        # POST /api/v1/conversations/{id}/receipts  —— 回执（delivered / read）
        # 🔴 必须排在 `/messages/to` 之前？不需要：`/messages/to` 要求 len>=2，
        #    这里的条件是 len==1，两者互斥。
        if parts[0] == "messages" and len(parts) == 1:
            return self._post_unified_message(body)
        # POST /api/v1/messages/{msg_id}/reactions      —— 给一条消息加表情（设计 §7.3）
        if (parts[0] == "messages" and len(parts) == 3
                and parts[2] == "reactions"):
            return self._post_message_reaction(parts[1], body)
        if (parts[0] == "conversations" and len(parts) == 3
                and parts[2] == "receipts"):
            return self._post_receipt(parts[1], body)
        # POST /api/v1/conversations/{id}/progress —— 工具进度（设计 §3.2）
        if (parts[0] == "conversations" and len(parts) == 3
                and parts[2] == "progress"):
            return self._post_conversation_progress(parts[1], body)
        # POST /api/v1/conversations/{id}/approvals —— 授权申请（agent 侧；设计 §11.2）
        if (parts[0] == "conversations" and len(parts) == 3
                and parts[2] == "approvals"):
            return self._post_conversation_approval(parts[1], body)
        # POST /api/v1/conversations/{id}/approvals/{aid}/resolve —— 人工决策（设计 §11.2）
        if (parts[0] == "conversations" and len(parts) == 5
                and parts[2] == "approvals" and parts[4] == "resolve"):
            return self._post_approval_resolve(parts[1], parts[3], body)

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
        return self._guard(self._do_delete)

    def _do_delete(self):
        path_parts, qs = self._parse_path()

        # 签发凭据只用于 /api/v1/invites*；出现在其它路由一律 403
        if self._is_invite_issuer_request() and not self._is_invite_route_path(path_parts):
            return self._send_error(
                403, "invite issuer credential is only valid on /api/v1/invites*")

        # /api/v1/messages/{msg_id}/reactions/{emoji}  —— 取消表情（设计 §7.3）
        # emoji 在路径里是 percent-encoded ⇒ 取出后必须 unquote（否则删不到原键）。
        if (len(path_parts) == 6 and path_parts[0] == "api"
                and path_parts[1] == "v1" and path_parts[2] == "messages"
                and path_parts[4] == "reactions"):
            return self._delete_message_reaction(path_parts[3],
                                                 unquote(path_parts[5]))

        # /api/v1/accounts/{uid}/device-keys[/{key_id}]  —— 吊销人类凭据（不删行）
        if (len(path_parts) in (5, 6) and path_parts[0] == "api"
                and path_parts[1] == "v1" and path_parts[2] == "accounts"
                and path_parts[4] == "device-keys"):
            return self._revoke_device_keys(
                path_parts[3], path_parts[5] if len(path_parts) == 6 else "")

        # /api/v1/invites/{invite_id} —— 撤销未用邀请（issue #14）
        if (len(path_parts) == 4 and path_parts[0] == "api"
                and path_parts[1] == "v1" and path_parts[2] == "invites"):
            return self._delete_invite(path_parts[3])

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

    def _account_payload(self, account, conn=None) -> dict:
        """账号的对外形状（目录接口用）。不回显任何凭据。"""
        agent_id = account.get("agent_id") or ""
        online = False
        if agent_id:
            own = conn is None
            conn = conn or get_connection()
            try:
                online = conn.execute(
                    "SELECT 1 FROM flute_connections WHERE agent_id = ?", (agent_id,)
                ).fetchone() is not None
            finally:
                if own:
                    conn.close()
        return {
            "uid": account["uid"],
            "handle": account["handle"],
            "display_name": account["display_name"],
            "framework": account.get("framework") or "",
            "status": account.get("status") or "active",
            "created_at": account.get("created_at"),
            "agent_id": agent_id,
            "online": online,
        }

    def _get_agent(self, value):
        """GET /api/v1/agents/{uid}（路径值也接受 handle / 历史 agent_id）。

        解析顺序 uid → handle → 别名（与发送一致）；重名 display_name 不在这里解析
        （路径就是「一个地址」，不是「一个名字」）。
        """
        account, reason = accounts.resolve(value)
        if not account:
            if reason == "ambiguous_display_name":
                return self._send_json({
                    "error": "display_name 重名，无法定位到唯一账号",
                    "hint": "用 uid 或 handle 寻址（GET /api/v1/agents?handle=xxx）",
                }, 409)
            return self._send_error(
                404, f"Agent '{value}' not found. 用 uid 或 handle 寻址（GET /api/v1/agents）")
        payload = self._account_payload(account)
        payload["matched_by"] = account.get("matched_by", "")
        return self._send_json(payload)

    def _list_agents(self, qs):
        """List registered agents. Optional ?name= / ?handle= filter.

        v4.4：每条记录附 ``protocol`` —— 适配器版本与协议状态（协商结果 /
        缺失类型 / 未处理记账），运维界面据此看出谁该升级。
        v5.0：每条追加 `uid` / `handle`（身份层）；`?handle=` 走账号目录精确查。
        """
        adapter_states = list_adapter_states()
        conn = get_connection()
        name_filter = qs.get("name", [None])[0]
        handle_filter = qs.get("handle", [None])[0]
        if handle_filter:
            conn.close()
            account, reason = accounts.resolve((handle_filter or "").strip())
            if not account:
                return self._send_error(404, f"handle '{handle_filter}' not found")
            return self._send_json(self._account_payload(account))
        if name_filter:
            rows = conn.execute(
                "SELECT agent_id, display_name, framework, created_at FROM flute_agents WHERE display_name = ?",
                (name_filter,)
            ).fetchall()
            if not rows:
                conn.close()
                return self._send_error(404, f"Agent '{name_filter}' not found")
            d = dict(rows[0])
            online = conn.execute(
                "SELECT 1 FROM flute_connections WHERE agent_id = ?", (d["agent_id"],)
            ).fetchone()
            conn.close()
            d["online"] = online is not None
            d["protocol"] = self._protocol_state_for(d["agent_id"], adapter_states)
            self._attach_identity(d, adapter_states)
            return self._send_json(d)

        rows = conn.execute(
            "SELECT agent_id, display_name, framework, created_at FROM flute_agents ORDER BY display_name"
        ).fetchall()
        online = {r["agent_id"] for r in conn.execute("SELECT agent_id FROM flute_connections").fetchall()}
        # v5.2（B1）：目录只列**活 agent** —— 人（kind='human'）与停用账号不是联系人。
        # 判据取身份层 `accounts`；没有账号行的存量目录行照旧列出（半迁移状态可见，
        # 与 `_attach_identity` 的「不隐藏」纪律一致）。
        not_live_agent = {r["uid"] for r in conn.execute(
            "SELECT uid FROM accounts WHERE kind <> 'agent' OR status <> 'active'"
        ).fetchall()}
        conn.close()
        result = []
        for r in rows:
            d = dict(r)
            d["online"] = d["agent_id"] in online
            d["protocol"] = self._protocol_state_for(d["agent_id"], adapter_states)
            d["kind"] = "agent"
            result.append(d)
        self._attach_identity(result, adapter_states, batch=True)
        result = [d for d in result
                  if not (d.get("uid") and d["uid"] in not_live_agent)]
        # 联系人顺序按 handle（身份层的地址）；没有 handle 的存量行退回 display_name。
        result.sort(key=lambda d: ((d.get("handle") or d.get("display_name") or "").lower(),
                                   d["agent_id"]))
        return self._send_json(result)

    def _attach_identity(self, rows, adapter_states=None, batch: bool = False) -> None:
        """给目录行补 `uid` / `handle`（v5.0 加法键）。

        批量时一次把「agent_id ⇒ uid」映射读出来，避免 N+1（目录接口是运维面，
        可能一次几百行）。映射不到 ⇒ uid/handle 为 None（半迁移状态可见，不隐藏）。
        """
        account_list = accounts.list_accounts()
        by_uid = {a["uid"]: a for a in account_list}
        targets = rows if isinstance(rows, list) else [rows]
        if batch:
            uid_map = {}
            for a in account_list:
                if a.get("agent_id"):
                    uid_map.setdefault(a["agent_id"], a["uid"])
            for d in targets:
                uid = uid_map.get(d.get("agent_id"))
                account = by_uid.get(uid) if uid else None
                d["uid"] = account["uid"] if account else None
                d["handle"] = account["handle"] if account else None
            return
        d = targets[0]
        account, _reason = accounts.resolve(d.get("agent_id") or "")
        d["uid"] = account["uid"] if account else None
        d["handle"] = account["handle"] if account else None

    # ── v4.4: GET /api/v1/onboarding ───────────────────────
    def _onboarding(self):
        """接入自述（机器可读）—— 每次现算，内容与协议真源 / 适配器清单同源。

        不缓存：缓存了就有「改完真源、接口还在报旧值」的窗口，而这正是自述最不能
        出错的地方（接入方照着它配）。构造成本是几次文件读，可以忽略。
        """
        return self._send_json(onboarding.build())

    # ── v4.4: GET /api/v1/health ───────────────────────────
    def _health(self):
        """存活探针：进程在 + 库可读。库打不开 ⇒ 503（不是 200 + 一句 error）。

        「进程活着」和「库可用」对调用方是两件事：只报进程在，接入方会把
        「数据目录权限不对」误判成「服务没问题」，然后卡在注册那一步。
        """
        payload = onboarding.health()
        return self._send_json(payload, 200 if payload.get("ok") else 503)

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

    def _connection_health(self, qs):
        """GET /api/v1/connections?limit=（v4.6 连接层健康面，只读、不含正文）

        「连接可用性」的证据面：谁连着 / 常驻队列里压了几条 / 有多少条待投 /
        最近的连接层告警是什么。设计依据 docs/design/message-reliability.md 附录
        （验收「可观测」一项：NO QUEUE 与堆积都要看得见，而不是沉在 stderr 里）。
        """
        limit_raw = (qs.get("limit", ["20"])[0] or "").strip()
        try:
            limit = max(1, min(int(limit_raw or 20), 200))
        except ValueError:
            return self._send_error(400, f"limit 需为整数（收到 {limit_raw!r}）")

        with _ws_lock:
            # P2：`_ws_connections` 按 uid 分桶 ⇒ 「在不在线」看该 agent 的连接计数；
            # 队列深度把该账号**每台设备**的常驻队列都算上（legacy 队列只算一次）。
            connected = {a: n > 0 for a, n in _ws_refcount.items()}
            queue_depth = {a: q.qsize() for a, q in _ws_queues_by_agent.items()}
            for (uid_key, dev), q in _ws_device_queues.items():
                meta = _ws_device_meta.get((uid_key, dev)) or {}
                aid = meta.get("agent_id") or uid_key
                if dev == _ws_default_device_id(aid):
                    continue                    # legacy 队列已在上面计过
                queue_depth[aid] = queue_depth.get(aid, 0) + q.qsize()
            last_seen = dict(_ws_last_seen)
            devices_by_agent: dict = {}
            device_idle_by_agent: dict = {}
            for (uid_key, dev), _q in _ws_device_queues.items():
                meta = _ws_device_meta.get((uid_key, dev)) or {}
                aid = meta.get("agent_id") or uid_key
                devices_by_agent.setdefault(aid, set()).add(dev)
            for uid_key, devs in _ws_connections.items():
                for dev in devs:
                    meta = _ws_device_meta.get((uid_key, dev)) or {}
                    aid = meta.get("agent_id") or uid_key
                    device_idle_by_agent.setdefault(aid, set()).add(dev)

        conn = get_connection()
        try:
            agents = [dict(r) for r in conn.execute(
                "SELECT agent_id, display_name FROM flute_agents ORDER BY agent_id"
            ).fetchall()]
            # 堆积口径**唯一实现**（docs/delivery-reliability.md §七）：归属 ≡ 补投（`_ws_pending_owed_to`）。
            # 逐 agent 行与全局面共用本快照，杜绝两处口径漂移。
            backlog = _ws_backlog_snapshot(conn)
            alerts = list_connection_alerts(limit=limit, conn=conn)
        finally:
            conn.close()

        now = time.time()
        items = []
        for row in agents:
            aid = row["agent_id"]
            # 归属口径 ≡ 补投口径 —— 只算**真欠此 agent** 的待投。
            # 旧口径（`aid in channel_id` 子串）把发送方也算成欠方，导致发送方
            # 的 `pending_dm` 永远清不掉、`oldest` 随时间等比增长（幻影 backlog）。
            slot = backlog.get(aid) or {"count": 0, "oldest_age_s": None,
                                        "oldest_msg_id": None}
            seen = last_seen.get(aid)
            items.append({
                "agent_id": aid,
                "display_name": row["display_name"],
                "connected": bool(connected.get(aid)),
                "queue_depth": int(queue_depth.get(aid, 0)),
                "queue_resident": aid in _ws_queues_by_agent or aid in devices_by_agent,
                # P2 多设备（加法）：这台 agent 的账号下有几台设备、哪几台在线
                "devices": sorted(devices_by_agent.get(aid, ())),
                "devices_online": sorted(device_idle_by_agent.get(aid, ())),
                "pending_dm": slot["count"],
                # 可观测口径（本卡要求 4）：深度 + oldest（秒 / 条目 id）直接可读，
                # 便于后续按 `pending_oldest_age_s` 做告警，而不必自己重算。
                "pending_oldest_age_s": (round(slot["oldest_age_s"], 1)
                                         if slot["oldest_age_s"] is not None else None),
                "pending_oldest_msg_id": slot["oldest_msg_id"],
                "last_seen_age_s": (round(now - seen, 1) if seen else None),
            })

        # 全局面（单点告警口径）：与逐 agent 行同一 `_ws_backlog_snapshot()`，
        # 监控只需读一个数字即可对「整体滞留」告警。
        _ages = [s["oldest_age_s"] for s in backlog.values()
                 if s["oldest_age_s"] is not None]
        metrics = {
            "pending_dm_total": sum(s["count"] for s in backlog.values()),
            "pending_oldest_age_s": (round(max(_ages), 1) if _ages else None),
            "retention_ttl_hours": _WS_REPLAY_TTL_HOURS,
            "retention_sweep_enabled": _WS_REPLAY_TTL_HOURS > 0,
            # v5.1 事件流：当前 SSE 订阅者数（断线不退订 ⇒ 这个数只涨不落，
            # 一眼可判「有没有泄漏」；设计 §八 的 `/stream` 靠它做可观测）。
            "im_stream_subscribers": im_events.subscriber_count(),
            "im_events_db": im_events.events_db_path(),
        }

        return self._send_json({
            "capabilities": CONNECTION_HEALTH_CAPABILITY,
            "knobs": {
                "queue_resident": _WS_QUEUE_RESIDENT,
                "push_alert": _WS_PUSH_ALERT,
                # v4.8 F2 收口：同一 agent 同一次失联只打第一行日志（DB 仍逐条记账）
                "alert_dedup": _WS_ALERT_DEDUP,
                "idle_ping": _WS_IDLE_PING,
                "ping_interval": _WS_PING_INTERVAL,
                "ping_timeout": _WS_PING_TIMEOUT,
                # v4.7 P1：补投时效 / 待投堆积判据（enabled=False ⇒ 该层已摘除）
                "replay_ttl_hours": _WS_REPLAY_TTL_HOURS,
                "replay_ttl_enabled": _WS_REPLAY_TTL_HOURS > 0,
                "backlog_max_age": _WS_BACKLOG_MAX_AGE,
                "backlog_max_count": _WS_BACKLOG_MAX_COUNT,
                "backlog_sweep_interval": _WS_BACKLOG_SWEEP_INTERVAL,
            },
            "metrics": metrics,
            "agents": items,
            "alerts": alerts,
        })

    # ── 一次性注册邀请（issue #14）──────────────────────────────────
    def _post_invite(self, body):
        """`POST /api/v1/invites` —— 按人类签发一次性注册邀请（明文只回一次）。"""
        if not self._invite_route_authorized():
            return self._send_error(
                403, "invite issuer credential required (FLUTE_INVITE_ISSUER_TOKEN)")
        raw_uid = str(body.get("for_uid") or "").strip()
        if not raw_uid:
            return self._send_error(400, "for_uid is required")
        try:
            for_uid = identity.normalize_uid(raw_uid)
        except identity.InvalidUID as exc:
            return self._send_error(400, str(exc))
        try:
            result = invites.issue_invite(
                for_uid,
                ttl_minutes=body.get("ttl_minutes"),
                note=body.get("note") or "",
            )
        except invites.InviteError as exc:
            return self._send_json({"error": str(exc), "code": exc.code}, exc.status)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="invites:issue")
        # 🔴 只记 invite_id / for_uid，绝不打印明文邀请码
        _ws_out(f"[flute] invite issued: invite_id={result['invite_id']} "
                f"for_uid={result['for_uid']} expires_at={result['expires_at']}")
        return self._send_json(result, 201)

    def _list_invites(self, qs):
        """`GET /api/v1/invites?for_uid=` —— 元数据列表（无明文、无哈希）。"""
        if not self._invite_route_authorized():
            return self._send_error(
                403, "invite issuer credential required (FLUTE_INVITE_ISSUER_TOKEN)")
        raw_uid = (qs.get("for_uid", [""])[0] or "").strip()
        for_uid = None
        if raw_uid:
            try:
                for_uid = identity.normalize_uid(raw_uid)
            except identity.InvalidUID as exc:
                return self._send_error(400, str(exc))
        try:
            rows = invites.list_invites(for_uid)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="invites:list")
        return self._send_json(rows)

    def _delete_invite(self, invite_id):
        """`DELETE /api/v1/invites/{invite_id}` —— 撤销未用邀请。"""
        if not self._invite_route_authorized():
            return self._send_error(
                403, "invite issuer credential required (FLUTE_INVITE_ISSUER_TOKEN)")
        try:
            result = invites.revoke_invite(invite_id)
        except invites.InviteError as exc:
            return self._send_json({"error": str(exc), "code": exc.code}, exc.status)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="invites:revoke")
        _ws_out(f"[flute] invite revoked: invite_id={invite_id}")
        return self._send_json(result)

    def _register_agent(self, body):
        """注册智能体（真源 §六）。

        三条通道，同一入口：
          · **新路径**（给 `handle`）：`{handle, display_name, framework}`
            → `201 {uid, handle, agent_key}`（明文 key 只在这里出现一次）
          · **接管路径**（给 `legacy_id`）：`{legacy_id, handle?, display_name}`
            → 该 `legacy_id` 已有账号 ⇒ **不新建**，轮换凭据并返回
            `201 {uid, handle, agent_key, adopted: true}`
            （重复注册由此变成幂等 —— 不会再有「一个智能体两套身份」）
          · **存量路径**（给 `agent_id`，老调用方）：行为与形状不变，额外落一个账号 +
            别名（过渡期双写），响应**追加** `uid` / `handle`（旧键逐字不动）

        鉴权：平台管理员（admin token）或**邀请码**（`FLUTE_INVITE_CODE` 环境变量 /
        仓库根 `.invite_code`，一行一个；或 `POST /api/v1/invites` 签发的一次性邀请，
        见 issue #14）。两者都没配 ⇒ 只剩管理员通道。

        一次性邀请在**真正要建号/接管时**才由 `consume_invite()` 原子消费：
        被 403/400 拒绝的请求不会烧掉邀请码，并发两次只有一次能消费成功。
        """
        principal = self._principal()
        is_admin = principal["kind"] == "admin"
        handle_raw = str(body.get("handle") or "").strip()
        legacy_id = str(body.get("legacy_id") or "").strip()
        if legacy_id:
            return self._register_with_legacy_id(
                body, legacy_id, handle_raw, is_admin=is_admin)
        if handle_raw:
            return self._register_account(body, handle_raw, is_admin=is_admin)

        # ── 存量路径：agent_id 主导（老适配器 / 老脚本）────────────────
        if not is_admin:
            if not self._invite_candidates(body):
                return self._send_error(
                    403, "Admin token or invite code required. Use Authorization: Bearer ***")
            # 邀请码只能走新路径：老路径能指定任意 agent_id，等于身份可伪造
            return self._send_error(
                403, "存量注册（agent_id）只接受平台管理员凭据；邀请码请改用 handle 注册")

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
        except sqlite3.IntegrityError:
            # 唯一约束命中 = **真的**重名（agent_id / token 撞了；display_name 已不唯一）
            return self._send_error(409, f"Agent already exists: {agent_id}")
        except sqlite3.OperationalError as exc:
            # v4.12 🔴 写锁排队超时**不是**「已存在」：伪 409 会让调用方以为注册成功
            # （跳过后续注册），随后发给它的每条消息都是 404「对方不存在」
            # ⇒ 静默半死。写冲突一律回 503（可判读、可重试）。
            return self._db_write_conflict(exc, op="agents:register")
        finally:
            conn.close()

        # v5.0 过渡期双写：账号（uid）+ 别名（agent_id ⇒ uid）。失败只降级不改口。
        account = None
        try:
            account = accounts.ensure_account_for_legacy_agent(
                agent_id, display_name, framework)
        except Exception as exc:  # pragma: no cover - 身份层降级不得拖死存量注册
            _ws_log(f"[flute][WARN] identity backfill on register failed for {agent_id}: "
                    f"{type(exc).__name__}: {exc}")

        _ws_out(f"[flute] Agent registered: {agent_id} ({display_name})")

        response = {
            "agent_id": agent_id,
            "display_name": display_name,
            "flute_token": flute_token,
            "framework": framework,
            "registered": True,
        }
        if account:
            response["uid"] = account["uid"]
            response["handle"] = account["handle"]
        return self._send_json(response, 201)

    # ── v5.0: POST /api/v1/agents（handle 路径）─────────────
    def _register_with_legacy_id(self, body, legacy_id, handle_raw, *, is_admin):
        """带 `legacy_id` 的注册：**能解析到既有账号就接管，不新建**（幂等注册）。

        为什么需要它：存量 `shepherd:<profile>` 由 `backfill_legacy_agents()` 先建了
        账号（handle=`shepherd-<profile>`，**没有 key**）。客户端首次注册若直接走新建，
        同一个智能体会得到第二套身份（别名指旧的、`agent.json` 指新的）。
        接管把这条路径折成幂等：**解析得到就永远不产生第二个账号**。

        鉴权边界（真源 §六「接管」）：

          · 回环来源 **且** 该账号尚无任何 key ⇒ 邀请码即可接管（装机首启的常态）
          · 公网来源，或该账号已有 key ⇒ 必须 `admin token`；只有邀请码 ⇒ 403
          · 已有 key 的账号不再被「顺手」接管（否则任何人都能把在线身份挤下线）

        名字守卫：`handle` 必须是该存量身份自己的名字（等于 `muyangren(-…)` 或
        `shepherd-muyangren(-…)`）；拿 `shepherd:muyangren` 却要 `other-agent-a`
        ⇒ 400。它防的是身份混淆，**不是**鉴权 —— 鉴权看凭据。
        """
        if handle_raw and not identity.handle_matches_legacy_id(handle_raw, legacy_id):
            accepted = " / ".join(identity.legacy_handle_prefixes(legacy_id)) or "（无）"
            return self._send_error(
                400,
                f"handle '{handle_raw}' 与 legacy_id '{legacy_id}' 不是同一个身份"
                f"（该存量身份只接受：{accepted}，或 '<前缀>-…'）",
            )

        uid = accounts.uid_for_agent_id(legacy_id)
        account = accounts.get_by_uid(uid) if uid else None
        if not account:
            # 解析不到 ⇒ 走原有新建路径（handle 冲突仍然 409）。
            if not handle_raw:
                return self._send_error(
                    400,
                    f"legacy_id '{legacy_id}' 解析不到既有账号；要新建请同时给 handle",
                )
            return self._register_account(body, handle_raw, is_admin=is_admin)

        has_key = accounts.count_keys(account["uid"]) > 0
        if not is_admin:
            if has_key:
                return self._send_json({
                    "error": "该身份已有凭据，接管需管理员",
                    "code": "identity_already_claimed",
                    "uid": account["uid"],
                    "handle": account["handle"],
                    "hint": "已有 agent.json 的机器直接用既有凭据即可；"
                            "确实要换客户端，请管理员用 admin token 接管（会轮换凭据）",
                }, 403)
            if not self._is_loopback():
                return self._send_json({
                    "error": "接管既有身份只允许「本机回环 + 邀请码」或「管理员凭据」",
                    "code": "adoption_requires_admin",
                    "uid": account["uid"],
                    "handle": account["handle"],
                    "hint": "公网来源请让管理员用 admin token 接管",
                }, 403)
            # 鉴权最后一道（在真正接管前）：静态码放行 / 一次性邀请原子消费
            if not self._consume_operator_invite(body, used_by_uid=account["uid"]):
                return self._send_error(
                    403, "Admin token or invite code required. Use Authorization: Bearer ***")

        # 先补齐传输面（消息/连接仍以 agent_id 为键），**再**轮换凭据：
        # 传输面失败时账号还没被动过，调用方可以原样重试。
        try:
            transport_id = self._ensure_transport_row(account)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="agents:register:adopt")

        try:
            agent_key = accounts.rotate_agent_key(account["uid"], label="adopt")
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="agents:register:adopt")

        _ws_out(f"[flute] Agent adopted: {account['handle']} uid={account['uid']} "
                f"legacy_id={legacy_id} (key rotated, 未新建账号)")
        resp = {
            "uid": account["uid"],
            "handle": account["handle"],
            "display_name": account["display_name"],
            "framework": account.get("framework") or "",
            "agent_id": transport_id,
            "agent_key": agent_key,
            "adopted": True,
        }
        # 客户端带来的 uid 与既有账号不一致：以**既有账号**为准，并显式回告，
        # 让内核把本地预铸的 uid 换成真值（不静默改号）。
        proposed = str(body.get("uid") or "").strip().upper()
        if proposed and proposed != account["uid"]:
            resp["uid_proposed_ignored"] = proposed
            _ws_out(f"[flute] adopt: 客户端预铸 uid={proposed} 与既有 {account['uid']} "
                    f"不一致 —— 以既有为准")
        return self._send_json(resp, 201)

    def _ensure_transport_row(self, account) -> str:
        """接管时保证账号有 `flute_agents` 行，返回其传输面 `agent_id`。

        缺行就用 `agent_id = uid` 补一行：占位凭据与注册路径同口径（`agent_key:` 前缀
        ＋ 随机串，**不可用**且唯一），真凭据只落 `agent_keys` 的哈希。
        """
        uid = account["uid"]
        agent_id = accounts.agent_id_for_uid(uid)
        if agent_id:
            return agent_id
        placeholder = "agent_key:unbound:" + secrets.token_hex(16)
        conn = get_connection()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO flute_agents"
                " (agent_id, display_name, framework, flute_token) VALUES (?, ?, ?, ?)",
                (uid, account["display_name"], account.get("framework") or "", placeholder),
            )
            conn.commit()
        finally:
            conn.close()
        return uid

    def _register_account(self, body, handle_raw, *, is_admin=None):
        """按 `handle` 注册一个账号，返回一次性明文 `agent_key`。

        可选 `uid`：由**内核铸造**并带来的身份（统一 UID 设计 §3）。给了就用它，
        不给仍由牧笛自铸（独立牧笛 / 老调用方）。带了别人的 uid ⇒ 409，绝不静默换号。

        鉴权：`is_admin`（admin token）或邀请码（静态码 / 一次性邀请）。非管理员在
        真正建号前调用统一 `consume_invite()`；一次性邀请的 `used_by_uid` 记的是
        本次将要创建的账号 uid。
        """
        if is_admin is None:
            is_admin = self._principal().get("kind") == "admin"
        display_name = str(body.get("display_name") or "").strip()
        framework = str(body.get("framework") or "").strip()
        if not display_name:
            return self._send_error(400, "display_name is required")
        kind = str(body.get("kind") or "agent").strip().lower()
        if kind not in ("agent", "app"):
            return self._send_error(400, f"kind 取值非法（agent / app）：{kind!r}")
        owner_uid = str(body.get("owner_uid") or "").strip()
        if kind == "app":
            if not owner_uid:
                return self._send_error(400, "kind='app' 必须有 owner_uid（应用要有人负责）")
            try:
                owner_uid = identity.normalize_uid(owner_uid)
            except identity.InvalidUID as exc:
                return self._send_error(400, str(exc))
            conn = get_connection()
            try:
                owner = conn.execute(
                    "SELECT kind, status FROM accounts WHERE uid = ?", (owner_uid,)
                ).fetchone()
            finally:
                conn.close()
            if not owner or owner["kind"] != "human" or owner["status"] != "active":
                return self._send_error(400, f"owner_uid {owner_uid} 不是有效的人类账号")
        try:
            handle = identity.normalize_handle(handle_raw)
        except identity.InvalidHandle as exc:
            return self._send_error(400, str(exc))

        proposed = str(body.get("uid") or "").strip()
        if proposed:
            try:
                proposed = identity.normalize_uid(proposed)
            except identity.InvalidUID as exc:
                return self._send_error(400, str(exc))
            conn = get_connection()
            try:
                existing = accounts.get_by_uid(proposed, conn=conn)
            finally:
                conn.close()
            if existing:
                return self._send_json({
                    "error": f"uid 已被占用（{proposed}）",
                    "code": "uid_taken",
                    "uid": existing["uid"],
                    "handle": existing["handle"],
                    "hint": "同一身份重复注册请带 legacy_id 走接管；换号请换 uid",
                }, 409)

        uid_to_use = proposed or None
        if not is_admin:
            if not self._invite_candidates(body):
                return self._send_error(
                    403, "Admin token or invite code required. Use Authorization: Bearer ***")
            # 已知 handle 冲突先拒：不让一个必然失败的请求烧掉一次性邀请码
            if accounts.get_by_handle(handle):
                return self._send_error(409, f"handle 已被占用，可换一个（{handle}）")
            # 一次邀请消费要记 used_by_uid ⇒ 先铸好本次账号 uid
            if not uid_to_use:
                for _ in range(3):
                    candidate = identity.new_uid()
                    conn = get_connection()
                    try:
                        clash = accounts.get_by_uid(candidate, conn=conn)
                    finally:
                        conn.close()
                    if not clash:
                        uid_to_use = candidate
                        break
            if not uid_to_use:
                return self._send_error(500, "注册失败：无法分配 uid，请重试")
            if not self._consume_operator_invite(body, used_by_uid=uid_to_use):
                return self._send_error(
                    403, "Admin token or invite code required. Use Authorization: Bearer ***")

        try:
            account = accounts.create_account(
                handle=handle, display_name=display_name, framework=framework,
                uid=uid_to_use)
        except sqlite3.IntegrityError as exc:
            if "accounts.uid" in str(exc) or "agent_accounts.uid" in str(exc):
                return self._send_json({
                    "error": "uid 已被占用（并发注册）", "code": "uid_taken",
                }, 409)
            return self._send_error(409, f"handle 已被占用，可换一个（{handle}）")
        except ValueError as exc:
            return self._send_error(400, str(exc))
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="agents:register:account")

        if not account:  # 理论不可达：create_account 要么返回账号要么抛
            return self._send_error(500, "注册失败：账号写入未返回结果，请重试")
        uid = account["uid"]
        if kind == "app":
            # 双写默认是 kind='agent'；应用在这里改口（同一行，不新建身份）
            conn = get_connection()
            try:
                conn.execute(
                    "UPDATE accounts SET kind='app', owner_uid=?, framework=?,"
                    " updated_at=datetime('now','localtime') WHERE uid=?",
                    (owner_uid, framework, uid),
                )
                conn.commit()
            finally:
                conn.close()
            account = accounts.get_by_uid(uid)
        agent_key = accounts.issue_agent_key(uid, label="register")
        # 传输面仍以 agent_id 为键 ⇒ 新账号让 agent_id = uid（一账号一行，天然唯一）。
        # flute_token 列是 NOT NULL UNIQUE 的存量凭据位：这里放一个**不可用**的占位
        # （该账号的凭据在 agent_keys，只存哈希），避免同一把 key 在两个地方各留一份。
        placeholder_token = "agent_key:" + identity.hash_agent_key(agent_key)
        conn = get_connection()
        try:
            conn.execute(
                "INSERT INTO flute_agents (agent_id, display_name, framework, flute_token)"
                " VALUES (?, ?, ?, ?)",
                (uid, display_name, framework, placeholder_token),
            )
            conn.execute(
                "INSERT INTO agent_aliases (alias, uid, note) VALUES (?, ?, ?)"
                " ON CONFLICT(alias) DO NOTHING",
                (handle, uid, "handle（注册时登记，便于按 handle 反查 agent_id）"),
            )
            conn.commit()
        except Exception as exc:
            conn.rollback()
            conn.close()
            try:  # 补偿：不留一个「有账号、无目录行」的半死记录
                c = get_connection()
                c.execute("DELETE FROM agent_keys WHERE uid = ?", (uid,))
                c.execute("DELETE FROM agent_aliases WHERE uid = ?", (uid,))
                c.execute("DELETE FROM agent_accounts WHERE uid = ?", (uid,))
                c.commit()
                c.close()
            except Exception:  # pragma: no cover
                pass
            _ws_log(f"[flute][ERROR] register account {uid} directory row failed: {exc!r}")
            return self._send_error(500, "注册失败：目录写入异常，请重试")
        conn.close()

        _ws_out(f"[flute] Agent registered: {handle} uid={uid} "
                f"({display_name})")
        return self._send_json({
            "uid": uid,
            "handle": handle,
            "display_name": display_name,
            "framework": framework,
            "agent_id": uid,      # 兼容：老客户端把 agent_id 当传输面的键
            "agent_key": agent_key,
        }, 201)

    # ── B1: POST /api/v1/accounts（统一注册口，kind=agent|human）──────
    def _register_accounts(self, body):
        """`POST /api/v1/accounts` —— 账号注册的统一入口。

        · `kind='agent'`（缺省）⇒ 与 `POST /api/v1/agents` **同一段实现**
          （legacy_id 接管 / 邀请码鉴权 / 一次性 `agent_key` 逐字不变）。
        · `kind='human'` ⇒ 建 **或接管** 一个人类账号（只写 `accounts`，不进
          `agent_accounts` / `flute_agents` —— 人没有传输面的 `agent_id`）。

        人的三条硬约束（design `web-chat-multi-agent.md` §6 B1）：

          1. **必须带内核铸的 uid**：人的身份在身份账本里，牧笛只是投影。
             形状非法 ⇒ 400（不是「查不到」，是「根本不像一个 uid」）。
          2. **uid 已存在 ⇒ 幂等接管**：不新建第二行、不改既有 handle /
             display_name（以既有账号为准），回 200 + `adopted: true`，
             并把被忽略的候选值显式回告（不静默改人家的名字）。
          3. **一个号只能有一种 kind**：uid 已属于 agent ⇒ 409（否则同一个号
             既是人又是智能体，凭据体系会打架）。
        """
        kind = str(body.get("kind") or "agent").strip().lower()
        if kind == "agent":
            return self._register_agent(body)
        if kind == "app":
            handle = str(body.get("handle") or "").strip()
            if not handle:
                return self._send_error(400, "kind='app' 必须带 handle")
            return self._register_account(body, handle)
        if kind != "human":
            return self._send_error(400, f"kind 取值非法（human / agent / app）：{kind!r}")

        uid_raw = str(body.get("uid") or "").strip()
        if not uid_raw:
            return self._send_json({
                "error": "kind='human' 必须带 uid（内核身份账本铸的 16 位 uid）",
                "code": "uid_required",
                "hint": "牧笛不在人类账号上自铸 uid —— 自铸会让网页登录态、"
                        "飞书绑定、牧笛账号指向「同名的不同人」",
            }, 400)
        try:
            uid = identity.normalize_uid(uid_raw)
            handle = identity.normalize_handle(str(body.get("handle") or ""))
        except identity.InvalidUID as exc:
            return self._send_error(400, str(exc))
        except identity.InvalidHandle as exc:
            return self._send_error(400, str(exc))
        display_name = str(body.get("display_name") or "").strip()
        if not display_name:
            return self._send_error(400, "display_name is required")

        conn = get_connection()
        try:
            existing = accounts.get_unified_account(uid, conn=conn)
        finally:
            conn.close()
        if existing:
            if existing["kind"] != "human":
                return self._send_json({
                    "error": f"uid {uid} 已属于一个 {existing['kind']} 账号",
                    "code": "uid_kind_conflict",
                    "uid": uid,
                    "handle": existing["handle"],
                    "kind": existing["kind"],
                    "hint": "一个号只能有一种 kind（人 / 智能体凭据体系不同）",
                }, 409)
            payload = unified_messages.account_payload(existing)
            payload["created_at"] = existing["created_at"]
            payload["adopted"] = True
            if handle != existing["handle"]:
                payload["handle_ignored"] = handle
            if display_name != existing["display_name"]:
                payload["display_name_ignored"] = display_name
            if not self._account_operator_ok(body, used_by_uid=uid):
                return self._send_error(
                    403, "Admin token or invite code required. Use Authorization: Bearer ***")
            return self._send_json(payload, 200)

        if accounts.get_by_handle(handle):
            return self._send_error(409, f"handle 已被占用，可换一个（{handle}）")
        if not self._account_operator_ok(body, used_by_uid=uid):
            return self._send_error(
                403, "Admin token or invite code required. Use Authorization: Bearer ***")

        try:
            account = accounts.create_human_account(
                uid=uid, handle=handle, display_name=display_name,
                owner_uid=str(body.get("owner_uid") or "").strip())
        except identity.InvalidUID as exc:
            return self._send_error(400, str(exc))
        except sqlite3.IntegrityError as exc:
            if "accounts.uid" in str(exc):
                return self._send_json({
                    "error": "uid 已被占用（并发注册）", "code": "uid_taken", "uid": uid,
                }, 409)
            return self._send_error(409, f"handle 已被占用，可换一个（{handle}）")
        except ValueError as exc:
            return self._send_error(400, str(exc))
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="accounts:register:human")
        if not account:  # 理论不可达：要么返回账号要么抛
            return self._send_error(500, "注册失败：账号写入未返回结果，请重试")

        _ws_out(f"[flute] Human account registered: {handle} uid={uid}")
        payload = unified_messages.account_payload(account)
        payload["created_at"] = account["created_at"]
        payload["adopted"] = False
        return self._send_json(payload, 201)

    # ── B1: 人类凭据（device_key）：签发 / 清单 / 吊销 ────────────────
    def _account_operator_ok(self, body, *, used_by_uid: str = "") -> bool:
        """运维口鉴权：admin token 或邀请码 —— 与 `POST /api/v1/agents` 同一套。

        邀请码走统一 `consume_invite()`：静态码放行（兼容），一次性邀请原子消费。
        """
        if self._principal().get("kind") == "admin":
            return True
        return self._consume_operator_invite(body, used_by_uid=used_by_uid)

    def _device_key_authorized(self, uid: str, body) -> bool:
        """谁能动这台设备的凭据：管理员、该账号自己（已持有效 device_key）、或邀请码。"""
        principal = self._principal()
        if principal.get("kind") == "admin":
            return True
        if principal.get("kind") == "human" and principal.get("uid") == uid:
            return True
        return self._account_operator_ok(body, used_by_uid=uid)

    def _human_account_or_none(self, uid_value: str):
        """`(account, error_response)`：只接受形状合法的 uid，账号必须存在且是 human。"""
        try:
            uid = identity.normalize_uid(uid_value)
        except identity.InvalidUID as exc:
            return None, self._send_error(400, str(exc))
        account = accounts.get_unified_account(uid)
        if not account:
            return None, self._send_error(
                404, f"账号 {uid} 不存在（先用 POST /api/v1/accounts 建 human 账号）")
        if account["kind"] != "human":
            return None, self._send_json({
                "error": f"device_key 只发给人类账号（{uid} 是 {account['kind']}）",
                "code": "not_a_human_account",
                "hint": "智能体凭据走 POST /api/v1/agents（agent_key）",
            }, 400)
        return account, None

    def _issue_device_key(self, uid_value, body):
        """`POST /api/v1/accounts/{uid}/device-keys` —— 签发人类凭据（一次性明文）。

        库里只落哈希；`ttl_days` 缺省 30 天，`0` = 不过期；`label` 用来区分设备。
        """
        account, error = self._human_account_or_none(uid_value)
        if error is not None:
            return error
        uid = account["uid"]
        if not self._device_key_authorized(uid, body):
            return self._send_error(
                403, "需要 admin token / 邀请码，或该账号自己的 device_key")
        raw_ttl = body.get("ttl_days", unified_messages.DEVICE_KEY_TTL_DAYS)
        try:
            ttl_days = int(raw_ttl)
        except (TypeError, ValueError):
            return self._send_error(400, "ttl_days 必须是整数（天数；0 = 不过期）")
        if ttl_days < 0 or ttl_days > 3650:
            return self._send_error(400, "ttl_days 取值 0-3650（0 = 不过期）")
        label = str(body.get("label") or "").strip()
        try:
            record = accounts.issue_device_key_record(uid, label=label, ttl_days=ttl_days)
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="accounts:device-keys:issue")

        _ws_out(f"[flute] device_key issued: uid={uid} key_id={record['key_id']} "
                f"ttl={ttl_days}d label={label or '-'}")
        record.update({"uid": uid, "handle": account["handle"], "kind": "human"})
        return self._send_json(record, 201)

    def _list_device_keys(self, uid_value):
        """`GET /api/v1/accounts/{uid}/device-keys` —— 凭据清单（绝不回明文）。"""
        account, error = self._human_account_or_none(uid_value)
        if error is not None:
            return error
        return self._send_json({
            "uid": account["uid"],
            "handle": account["handle"],
            "device_keys": accounts.list_device_keys(account["uid"]),
        })

    def _revoke_device_keys(self, uid_value, key_id: str = ""):
        """`DELETE /api/v1/accounts/{uid}/device-keys[/{key_id}]` —— 吊销（不删行）。

        不带 `key_id` ⇒ 吊销该账号全部在用 device_key（「这台电脑丢了」的全量兜底）；
        带 ⇒ 只吊销那一把（`key_id` = 凭据哈希前缀，见签发响应）。
        """
        account, error = self._human_account_or_none(uid_value)
        if error is not None:
            return error
        uid = account["uid"]
        if not self._device_key_authorized(uid, {}):
            return self._send_error(
                403, "需要 admin token / 邀请码，或该账号自己的 device_key")
        try:
            revoked = accounts.revoke_device_keys(uid, key_id)
        except ValueError as exc:
            return self._send_error(400, str(exc))
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="accounts:device-keys:revoke")
        _ws_out(f"[flute] device_key revoked: uid={uid} "
                f"key_id={key_id or '*'} rows={revoked}")
        return self._send_json({"uid": uid, "key_id": key_id or "", "revoked": revoked})

    # ── B1: GET /api/v1/accounts（账号目录，只读）─────────────────
    def _list_accounts(self, qs):
        """`GET /api/v1/accounts?kind=&status=` —— 人与 agent 同表的账号目录。

        与 `/api/v1/agents` 的分工：那个是**智能体目录**（传输面 + 协议状态，
        给适配器看）；这个是**身份目录**（人也在里面，给内核/运维看）。
        """
        kind = (qs.get("kind", [""])[0] or "").strip().lower()
        status = (qs.get("status", [""])[0] or "").strip().lower()
        conn = get_connection()
        try:
            sql = ("SELECT uid, handle, display_name, kind, status, framework,"
                   " created_at FROM accounts")
            where, params = [], []
            if kind:
                where.append("kind = ?")
                params.append(kind)
            if status:
                where.append("status = ?")
                params.append(status)
            if where:
                sql += " WHERE " + " AND ".join(where)
            sql += " ORDER BY handle"
            rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
            online = {r["agent_id"] for r in conn.execute(
                "SELECT agent_id FROM flute_connections").fetchall()}
        finally:
            conn.close()
        for row in rows:
            agent_id = accounts.agent_id_for_uid(row["uid"]) or ""
            row["agent_id"] = agent_id
            row["online"] = bool(agent_id) and agent_id in online
        return self._send_json(rows)

    def _get_account(self, value):
        """`GET /api/v1/accounts/{uid|handle}` —— 单个账号（uid → handle → 别名）。"""
        conn = get_connection()
        try:
            account = unified_messages.find_account(conn, value)
        finally:
            conn.close()
        if account is None:
            return self._send_error(
                404, f"账号 '{value}' 不存在（用 uid 或 handle 查；GET /api/v1/accounts 可列目录）")
        payload = unified_messages.account_payload(account)
        payload["created_at"] = account["created_at"]
        agent_id = accounts.agent_id_for_uid(account["uid"]) or ""
        payload["agent_id"] = agent_id
        payload["online"] = self._agent_online(agent_id)
        return self._send_json(payload)

    def _agent_online(self, agent_id: str) -> bool:
        """该传输面 `agent_id` 现在有没有活连接 —— `flute_connections` 是唯一判据。"""
        if not agent_id:
            return False
        conn = get_connection()
        try:
            return conn.execute(
                "SELECT 1 FROM flute_connections WHERE agent_id = ?", (agent_id,)
            ).fetchone() is not None
        finally:
            conn.close()

    # ── v5.0: POST /api/v1/agents/self/keys ────────────────
    def _rotate_self_key(self):
        """轮换自己的凭据：旧 key **立即失效**，返回新明文一次（真源 §六）。"""
        principal = self._principal()
        if principal["kind"] not in ("agent", "app") or not principal.get("uid"):
            return self._send_error(
                401, "需要智能体凭据（Authorization: Bearer <agent_key>）")
        uid = principal["uid"]
        try:
            new_key = accounts.rotate_agent_key(uid, label="rotate")
        except sqlite3.OperationalError as exc:
            return self._db_write_conflict(exc, op="agents:self:keys")
        _ws_out(f"[flute] Agent key rotated: uid={uid} handle={principal.get('handle')}")
        return self._send_json({"uid": uid, "agent_key": new_key}, 201)

    # ── v5.0: POST /api/v1/agents/self/handle ──────────────
    def _rename_self_handle(self, body):
        """改 handle：冷却 30 天，旧 handle 自动进别名表（真源 §六）。"""
        principal = self._principal()
        if principal["kind"] not in ("agent", "app") or not principal.get("uid"):
            return self._send_error(
                401, "需要智能体凭据（Authorization: Bearer <agent_key>）")
        new_handle = str(body.get("handle") or "").strip()
        if not new_handle:
            return self._send_error(400, "handle is required")
        ok, status, message, account = accounts.set_handle(principal["uid"], new_handle)
        if not ok:
            payload = {"error": message, "uid": principal["uid"]}
            if status == 429:
                payload["retry_after_days"] = 30
            return self._send_json(payload, status)
        _ws_out(f"[flute] Agent renamed: uid={account['uid']} "
                f"{principal.get('handle')} -> {account['handle']}")
        return self._send_json({
            "uid": account["uid"],
            "handle": account["handle"],
            "display_name": account["display_name"],
            "renamed": True,
        }, 200)

    # ── v5.0: POST /api/v1/relations ───────────────────────
    def _create_relation(self, body):
        """建一条 parent→child 关系。

        🔴 只有 **parent 的凭据**能建（不信任 body 里的 parent_uid）；
        子账号拿自己的凭据来建「反向」关系 ⇒ 403（真源 §六）。
        关系**不授予任何权限** —— 建完不会让任何鉴权路径变宽。
        """
        principal = self._principal()
        if principal["kind"] not in ("agent", "app") or not principal.get("uid"):
            return self._send_error(
                401, "需要智能体凭据（Authorization: Bearer <agent_key>）")
        parent_uid = principal["uid"]
        raw_child = str(body.get("child_uid") or body.get("child") or "").strip()
        if not raw_child:
            return self._send_error(400, "child_uid is required")
        child, reason = accounts.resolve(raw_child)
        if not child:
            if reason == "ambiguous_display_name":
                return self._send_json({
                    "error": "child 用 display_name 指定且重名，无法唯一解析",
                    "hint": "用 uid 或 handle 指定 child",
                }, 409)
            return self._send_error(404, f"child '{raw_child}' not found（用 uid 或 handle）")
        ok, status, message = accounts.create_relation(
            parent_uid, child["uid"], body.get("relation") or "member")
        if not ok:
            return self._send_json({"error": message, "parent_uid": parent_uid,
                                    "child_uid": child["uid"]}, status)
        return self._send_json({
            "parent_uid": parent_uid,
            "child_uid": child["uid"],
            "relation": (body.get("relation") or "member"),
            "status": "active",
            "note": "关系只表达归属，不授予任何权限",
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

        # v5.4 🔒 动态令牌不得认领**已存在**的身份（2026-11-24 安全加固）：
        # 该端点经反代后 client_address 恒为 127.0.0.1 ⇒ 公网请求会被判为「本地可信」。
        # 若允许任意 agent_id，任何人可先用它冒用在线智能体；WS 按 agent_id 分桶，
        # 后到的连接还会把真身顶掉（close 4004）并收走私信。
        # 新身份仍可动态加入；已有身份必须走 /api/v1/agents（邀请码 / 管理员）拿 agent_key。
        conn = get_connection()
        try:
            taken = conn.execute(
                "SELECT 1 FROM flute_agents WHERE agent_id = ?", (agent_id,)
            ).fetchone()
            aliased = conn.execute(
                "SELECT 1 FROM agent_aliases WHERE alias = ?", (agent_id,)
            ).fetchone()
        finally:
            conn.close()
        if taken or aliased:
            return self._send_json({
                "error": f"身份已存在：{agent_id}",
                "code": "identity_taken",
                "hint": "已有身份请用邀请码/管理员在 /api/v1/agents 注册并拿 agent_key；"
                        "动态令牌只用于新身份。",
            }, 409)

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

        _ws_out(f"[flute] Token generated for: {agent_id} ({display_name})")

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
        receipts = []
        try:
            row = conn.execute("SELECT id, delivery_status FROM flute_messages WHERE id = ?", (msg_id_int,)).fetchone()
            if not row:
                return self._send_error(404, "Message not found")

            conn.execute(
                "UPDATE flute_messages SET delivery_status = 'delivered' WHERE id = ?",
                (msg_id_int,)
            )
            # 表情回执（设计 §7.4）：人类消息 pending → delivered ⇒ 插 system 👀。
            # 只在**真的发生转移**时插（重复 ack 不该把刚被回复撤掉的表情又贴回来）。
            if (row["delivery_status"] or "") != "delivered":
                receipts = reactions.add_receipts(conn, [msg_id_int])
            conn.commit()
        finally:
            conn.close()
        _append_reaction_events(receipts)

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
        """Point-to-point message. v5.0: 凭据决定发送方；`to` 认 uid / handle / 别名。

        发送方判据（真源 §七.2）：
          · **有凭据 ⇒ 以凭据为发送方**（body 里的 `from` / `sender` 一律忽略）
          · 无凭据 ⇒ 只有**本机回环**允许走兼容路径（body 里的 sender 按目录解析），
            其余一律 401 —— 公网无凭据发送等于身份可伪造
          · 发送方解析不到账号 ⇒ 401。**未知发送方的自动登记已移除**（那正是伪造口）：
            以前随便填 `from` 就能凭空造出一个身份并让别人回信给它。
        """
        principal = self._principal()
        if principal["kind"] == "invalid":
            return self._send_error(401, "凭据无效（Authorization: Bearer <agent_key>）")
        if principal["kind"] == "admin":
            return self._send_error(
                403, "发送必须用智能体凭据（admin token 只能管理目录）")
        if principal["kind"] == "human":
            # 人的收发走统一接口（design §9：旧接口保留给存量适配器）
            return self._send_error(
                403, "人的消息请用 POST /api/v1/messages（统一收发接口）")

        to_name = body.get("to", "").strip()
        content = body.get("content", "").strip()
        # v2.3 (+ v4.3: `deliver`, with `done` kept as a deprecated alias):
        # accept `type`, fall back to msg_type.
        msg_type = body.get("type", body.get("msg_type", SPEC.default_message_type()))
        story_id = body.get("story_id", "")
        origin = body.get("origin", "")

        if not to_name or not content:
            return self._send_error(400, "to and content are required")

        # ── 发送方：凭据优先，回环兜底 ──────────────────────────
        if principal["kind"] in ("agent", "app"):
            sender = principal["agent_id"] or principal["uid"]
            sender_uid = principal["uid"]
        else:
            if not self._is_loopback():
                return self._send_error(
                    401,
                    "无凭据的点对点发送只允许本机回环；公网请带 "
                    "Authorization: Bearer <agent_key>")
            raw_sender = str(body.get("from") or body.get("sender") or "").strip()
            if not raw_sender:
                return self._send_error(
                    401, "无凭据发送必须给 from（或 sender），且该发送方必须已在目录中")
            account, reason = accounts.resolve(raw_sender)
            if not account:
                return self._send_json({
                    "error": f"未知发送方 '{raw_sender}'：不在目录中，"
                             "自动登记已移除（这是身份伪造口）",
                    "code": "unknown_sender",
                    "hint": "先注册（POST /api/v1/agents）并带 agent_key 发送",
                }, 401)
            sender = account["agent_id"] or account["uid"]
            sender_uid = account["uid"]

        # ── 收件方：uid → handle → 别名 → display_name（仅唯一时）────
        target, reason = accounts.resolve(to_name)
        if not target:
            if reason == "ambiguous_display_name":
                return self._send_json({
                    "error": f"'{to_name}' 是重名 display_name，无法唯一确定收件方",
                    "code": "ambiguous_display_name",
                    "hint": "用 uid 或 handle 寻址（GET /api/v1/agents?handle=...）",
                }, 404)
            return self._send_json({
                "error": f"Agent '{to_name}' not found.",
                "hint": "用 uid 或 handle 寻址（GET /api/v1/agents 可列目录）",
            }, 404)

        conn = get_connection()
        target_agent_id = target["agent_id"] or target["uid"]
        target_uid = target["uid"]

        # 拒绝自发送（回音）—— agent_id 与 uid 任一相同都算自己
        if sender == target_agent_id or (sender_uid and sender_uid == target_uid):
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
                # v4.6 投递归属（加法）：重复投递也把会话状态摊开 —— 发送方拿到
                # `conversation.msg_id` 才能确认「这次重投对应我哪一条消息」。
                # 与成功响应同一道开关：`FLUTE_TERMINAL_GATE=off` 时不加（回落既有形状）。
                dup_receipt = None
                if terminal_gate_mode() != "off":
                    dup_conv = prev["conversation_id"] or ""
                    dup_receipt = conversation_receipt(
                        conversation_state(conn, dup_conv),
                        msg_type=msg_type, conversation_id=dup_conv,
                        msg_id=msg_id_raw)
                conn.close()
                duplicate = {
                    "message_id": prev["message_id"],
                    "status": "duplicate",
                    "duplicate": True,
                    "recipient": to_name,
                    "resolved_target": target_uid,
                    "conversation_id": prev["conversation_id"] or "",
                    "dm": True,
                    "reason": "同一 msg_id 重复投递：只处理一次（返回首投的消息 id）",
                }
                if dup_receipt is not None:
                    duplicate["conversation"] = dup_receipt
                return self._send_json(duplicate, 200)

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
                _ws_out(f"[flute] type alignment: code={_acode} mode={align_mode} "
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
                _ws_out(f"[flute] ownership rejected: code={_code} mode={gate_mode} "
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
                conn, msg_type=msg_type, conversation_id=requested_conv,
                msg_id=msg_id_raw)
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
                _ws_out(f"[flute] terminal gate: code={term_code} mode={term_mode} "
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
                                            conversation_id=conversation_id,
                                            msg_id=msg_id_raw)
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
        # ── v4.12 落库段：**有界**重试 ＋ 写冲突兜成 503 ────────────────
        # 判据：`break` 出来 ⇒ 消息**已落库**（下面全建立在这点上）；用尽次数仍是
        # 写冲突 ⇒ 503 且**未落库**（「503 ⇔ 未落库」是调用方可重试的唯一依据）。
        # 每轮先 `rollback()`：一次尝试里的 INSERT 不留半条 ⇒ 重试不制造重复行。
        row = None
        msg_id = None
        stored = {}
        for _attempt in range(1, _DB_WRITE_RETRY_ATTEMPTS + 1):
            try:
                # 落库与 seq 分配走**统一内核**（与新接口同一段代码）：
                # 旧接口在这里只是适配层 —— 门禁 / 幂等账本 / 终态落痕仍由本函数
                # 负责，存储面只有一处实现（`unified_messages.insert_message`）。
                stored = unified_messages.insert_message(
                    conn, channel_id=msg_channel, sender_label=sender,
                    target_label=to_name, sender_uid=sender_uid,
                    target_uid=target_uid, content=content, msg_type=msg_type,
                    story_id=story_id, origin=origin, to_name=to_name,
                    legacy_conversation_id=conversation_id,
                    client_msg_id=None,       # 旧接口的幂等账本是 flute_idempotency
                )
                msg_id = stored["id"]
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
                break
            except sqlite3.OperationalError as exc:
                conn.rollback()
                if _attempt < _DB_WRITE_RETRY_ATTEMPTS:
                    _ws_log(f"[flute][WARN] db write conflict: op=messages/to:insert "
                            f"attempt={_attempt}/{_DB_WRITE_RETRY_ATTEMPTS} — 整体重试：{exc}")
                    continue
                conn.close()
                return self._db_write_conflict(
                    exc, op="messages/to:insert", agent_id=target_agent_id)

        # 表情回执撤回（设计 §7.4）：落库之后才发事件（过程面晚于内容面）
        _append_reaction_events(stored.get("receipts_cleared"))

        # 落库**之后**：副账（宽容投递记账 / 会话回执）失败只降级、不改口。
        # 判据：消息已 commit ⇒ 结果就是 201；此刻回 503 会诱使调用方重试出重复消息。
        # v4.4 宽容但记账：类型不在接收方声明内（且非 strict）→ 照投，但记一笔，
        # 供该客户端的会话注入报告「有 N 条未处理消息（类型 X，原因：适配器旧）」。
        for _acct_id in precheck["account"]:
            try:
                record_undeliverable(_acct_id, msg_type, conn=conn)
            except sqlite3.OperationalError as exc:
                _ws_log(f"[flute][WARN] db write conflict (消息已落库 id={msg_id}，"
                        f"仅记账失败 account={_acct_id})：{exc}")
        # v4.5 会话回执（加法）：`FLUTE_TERMINAL_GATE=off` 时为 None ⇒ 响应回到既有形状
        receipt = None
        if term_mode != "off":
            try:
                receipt = conversation_receipt(conversation_state(conn, conversation_id),
                                               msg_type=msg_type,
                                               conversation_id=conversation_id,
                                               msg_id=msg_id_raw)
            except sqlite3.OperationalError as exc:
                _ws_log(f"[flute][WARN] db read conflict (消息已落库 id={msg_id}，"
                        f"回执降级为省略)：{exc}")
        # WS 帧（唯一形状来源 = `message_payload()`，#11）：`dm` / `to` 是旧调用点键，
        # 只作为显式废弃别名带出（旧适配器读它们；身份仍只看 sender_uid）。
        msg_dict = unified_messages.ws_message_frame(
            conn, row, uid=target_uid,
            extra={"dm": True, "to": to_name})
        conn.close()

        # 事件账本（P0-A）：旧接口落库的 1:1 消息也要进事件面 —— 网页客户端要看到的
        # 不只是「人发的」，还有「agent 回的」，而 agent 回包走的是旧接口（`/messages/to`）。
        self._emit_im_event(msg_id)

        # Push to target agent via delayed queue
        _enqueue_delayed(target_agent_id, msg_dict)

        response = {
            "message_id": msg_id,
            "status": msg_dict["delivery_status"],
            "recipient": to_name,
            # v5.0 身份：回显本次解析到的 uid（发送方据此确认「我发给了谁」，
            # 而不是确认「我写下的那个名字」——重名时代这两个不是一回事）
            "resolved_target": target_uid,
            "resolved_target_handle": target["handle"],
            "sender_uid": sender_uid,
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
    #  统一收发（P1）：人 / agent 同一套（design §5 §7 §8 §9）
    # ═══════════════════════════════════════════════════════
    def _unified_request(self, fn, *args):
        """统一接口的请求边界：`MessageApiError` ⇒ 可判读的 JSON（不拔连接）。"""
        try:
            return fn(*args)
        except unified_messages.MessageApiError as exc:
            return self._send_json(exc.payload(), exc.status)

    def _account_principal(self, conn):
        """新接口的身份：**凭据** ⇒ `accounts` 行。

        🔴 与旧接口的差别只在这一点：**没有**「本机回环免凭据」兼容路径。
        design §8：发消息的 sender 只从凭据来 —— 回环通道是存量适配器的过渡面，
        不该长进新接口（否则新接口一上线就自带一个「本机可伪造任何身份」的口）。
        """
        principal = self._principal()
        kind = principal.get("kind")
        if kind == "invalid":
            raise unified_messages.Unauthorized("凭据无效（Authorization: Bearer ***）")
        if kind == "admin":
            raise unified_messages.Forbidden(
                "admin token 不是账号身份：新接口要 agent_key / device_key",
                code="admin_not_an_account")
        uid = principal.get("uid") or ""
        if kind not in ("agent", "human") or not uid:
            raise unified_messages.Unauthorized(
                "需要账号凭据（Authorization: Bearer ***：agent_key / device_key）")
        account = unified_messages.find_account(conn, uid)
        if account is None:
            raise unified_messages.Unauthorized(
                f"凭据对应的账号 {uid} 不在 accounts 表（身份层未迁移）")
        if (account["status"] or "") != "active":
            raise unified_messages.Forbidden("账号已停用", code="account_disabled")
        return account

    # ═══════════════════════════════════════════════════════
    #  附件（设计 §四）：上传 / 鉴权下载
    #  · 上传 `POST /api/v1/files`（multipart，字段名 file）
    #  · 下载 `GET  /api/v1/files/{file_id}`（流式）
    #  · 发送 `POST /api/v1/messages` 的 `meta.attachments` 归属校验见
    #    `_do_post_unified_message`（与落库同一事务）
    # ═══════════════════════════════════════════════════════
    def _post_file_upload(self):
        return self._unified_request(self._do_post_file_upload)

    def _do_post_file_upload(self):
        """上传 ⇒ `201 {file_id, name, mime, size, sha256}`。

        鉴权与发消息**同一套**（`_account_principal`）：新接口没有「本机回环免凭据」
        的兼容路径，未登录不得写入存储（防匿名把磁盘塞满，设计 §七）。
        上限 25MB（`FLUTE_MAX_FILE_BYTES` 可覆盖）⇒ 超限 `413`。
        """
        conn = get_connection()
        try:
            account = self._account_principal(conn)          # 401 / 403
            raw = self._read_upload_body()                   # 400 / 413（含排空）
            part = files.pick_file_part(
                files.parse_multipart(self.headers.get("Content-Type", ""), raw))
            data = part["data"]
            limit = files.max_file_bytes()
            if len(data) > limit:
                raise files.PayloadTooLarge(
                    f"文件超过 {files.human_mb(limit)} 上限",
                    code="file_too_large",
                    extra={"max_bytes": limit, "size": len(data)})
            name = files.normalize_name(part["filename"], "file")
            mime = files.normalize_mime(part["content_type"], name)
            stored = files.save_upload(conn, owner_uid=account["uid"], name=name,
                                       mime=mime, data=data)
        finally:
            conn.close()
        payload = {key: stored[key] for key in
                   ("file_id", "name", "mime", "size", "sha256")}
        return self._send_json(payload, 201)

    def _read_upload_body(self) -> bytes:
        """读 multipart 上传体：**先看声明长度、再有界读**。

        超限时仍然把请求体**读掉**再回 413：一读到上限就回 413 关连接，客户端多半
        在 write 侧看到 `BrokenPipe`（那个 413 就丢了）。声明的长度超过
        `files.UPLOAD_READ_CEILING`（64MB）时才不排空 —— 那种请求是恶意的或配置错的，
        不值得为它把内存读爆。
        """
        ctype = self.headers.get("Content-Type", "") or ""
        if not ctype.lower().startswith("multipart/form-data"):
            raise unified_messages.BadRequest(
                "需要 multipart/form-data（字段名 file）", code="not_multipart")
        try:
            declared = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            declared = 0
        if declared <= 0:
            raise unified_messages.BadRequest(
                "上传体为空（缺 Content-Length）", code="empty_upload")
        limit = files.max_file_bytes()
        want = min(declared, files.UPLOAD_READ_CEILING)
        buffer = bytearray()
        while len(buffer) < want:
            chunk = self.rfile.read(min(files.CHUNK, want - len(buffer)))
            if not chunk:
                break
            buffer.extend(chunk)
        if declared > files.UPLOAD_READ_CEILING:
            raise files.PayloadTooLarge(
                f"文件超过 {files.human_mb(limit)} 上限", code="file_too_large",
                extra={"max_bytes": limit, "declared": declared})
        return bytes(buffer)

    def _get_file(self, file_id):
        return self._unified_request(self._do_get_file, unquote(file_id))

    def _do_get_file(self, file_id):
        """下载 ⇒ 流式字节（`Content-Type` / `Content-Disposition` 按落库记录）。

        判权两级（设计 §4.3 v1）：未被任何消息引用 ⇒ 只有 `owner_uid` 可下；已被
        引用 ⇒ 该消息所在会话的参与者可下。无权 **403**，不用 404 遮掩 ——
        `file_id` 是不可枚举的 ULID，这里需要的是能排障的语义。
        """
        conn = get_connection()
        try:
            uid = self._account_principal(conn)["uid"]       # 401 / 403
            row = files.get_file(conn, file_id)
            if row is None:
                raise unified_messages.NotFound(f"附件 '{file_id}' 不存在")
            allowed, reason = files.download_verdict(conn, row, uid)
            path = files.abs_path(row)
            mime = row["mime"] or "application/octet-stream"
            name = row["name"] or row["file_id"]
        finally:
            conn.close()
        if not allowed:
            _ws_out(f"[flute] file download denied: uid={uid} file={file_id} "
                    f"reason={reason}")
            raise unified_messages.Forbidden(
                "无权下载该附件（只有上传者，或引用它的消息所在会话的参与者可以下载）",
                code="file_forbidden")

        try:
            handle = open(path, "rb")
        except OSError as exc:
            # 库里有行、盘上没字节 ⇒ 磁盘与库不一致（运维问题，不是 404 能遮的）
            _ws_log(f"[flute][ERROR] file bytes missing: id={file_id} {path} "
                    f"{type(exc).__name__}: {exc}")
            raise unified_messages.NotFound(
                "附件记录存在，但磁盘上的字节已丢失（库与磁盘不一致）",
                code="file_bytes_missing")
        try:
            size = os.fstat(handle.fileno()).st_size
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition",
                             files.content_disposition(mime, name))
            # 上传的字节按「记录的类型」回，并禁止浏览器猜类型：一纸 HTML/SVG 若被
            # 当页面执行，就是同源存储型 XSS（`inline` 白名单里也不含 svg）。
            self.send_header("X-Content-Type-Options", "nosniff")
            # 鉴权内容不进共享缓存；不同凭据看到的东西不同 ⇒ 明确 Vary
            self.send_header("Cache-Control", "private, max-age=0, must-revalidate")
            self.send_header("Vary", "Authorization, Cookie")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            shutil.copyfileobj(handle, self.wfile, files.CHUNK)   # 流式，不整读
        finally:
            handle.close()

    # ── POST /api/v1/messages ────────────────────────────────
    def _post_unified_message(self, body):
        return self._unified_request(self._do_post_unified_message, body)

    def _do_post_unified_message(self, body):
        """统一发送：人 / agent / 人→agent 全走这一段。

        `BEGIN IMMEDIATE` 是硬要求：seq 分配 = 「读 last_seq + 写 last_seq」，
        在 DEFERRED 事务里两个并发发送会读到同一个 `last_seq` 然后撞唯一约束。
        """
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            try:
                conn.execute("BEGIN IMMEDIATE")
                # 附件归属校验（设计 §4.4）：与落库**同一事务** —— 校验过了才能落库，
                # 落不进去就一定没过校验（不会出现「消息进了但附件是空的」这种半条记录）。
                # 非法一律 400：见 files.validate_message_attachments 的判据。
                files.validate_message_attachments(
                    conn, body.get("meta"), sender_uid=account["uid"])
                result = unified_messages.send_message(
                    conn,
                    sender_uid=account["uid"],
                    to=str(body.get("to") or ""),
                    msg_id=body.get("msg_id"),
                    msg_type=str(body.get("type") or body.get("msg_type") or ""),
                    content=body.get("content") or "",
                    meta=body.get("meta"),
                    conversation_id=str(body.get("conversation_id") or ""),
                )
                conn.commit()
            except unified_messages.MessageApiError:
                conn.rollback()
                raise
            except sqlite3.OperationalError as exc:
                # 写锁排队超时 ⇒ 503 且**未落库**（可判读、可重试）
                conn.rollback()
                return self._db_write_conflict(exc, op="messages:send")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

        if not result["duplicate"]:
            # 事件面先于投递面：网页客户端靠 SSE，看到的时间应不晚于 agent。
            self._emit_im_event(result["message_id"])
            # 表情回执撤回（设计 §7.4）：对端智能体的新消息让之前的 👀 消失
            _append_reaction_events(result.get("receipts_cleared"))
            self._push_unified_message(result["message_id"], result["resolved_target"],
                                       result["to"])
        payload = {
            "msg_id": result["msg_id"],
            "conversation_id": result["conversation_id"],
            "seq": result["seq"],
            "created_at": result["created_at"],
            "status": "stored",
            "duplicate": result["duplicate"],
            "message_id": result["message_id"],
            "msg_type": result["msg_type"],
            "sender_uid": result["sender_uid"],
            "to": result["to"],
            "resolved_target": result["resolved_target"],
        }
        return self._send_json(payload, result["status"])

    def _push_unified_message(self, message_id, target_uid, to_label):
        """把新消息推给收件方的**所有设备**（P2：人 / agent 同一套）。

        收件方是 agent ⇒ 用它的 `agent_id` 作传输键（老适配器的队列口径不变）；
        是人 ⇒ 用 `uid`（她/他用 device_key 挂 WS 时按 uid 分桶）。

        🔴 人还没有 WS 设备时**不再静默返回**：消息已在 `pending_deliveries`
        里（落库即入队），由 `_notify_participant` 写一条 `no_connection` 告警，
        等网页端下一次 HTTP 拉取 / WS 重连补投。
        """
        conn = get_connection()
        try:
            row = conn.execute(
                "SELECT * FROM flute_messages WHERE id = ?",
                (int(message_id),)).fetchone()
            if row is None:
                return
            # WS 帧：唯一形状来源 = `message_payload()`（#11）。`sender_kind` /
            # `sender_uid` 由 payload 给出（人发的 vs A2A 两种模式，适配器要能分辨）；
            # `dm` / `to` 是旧调用点键，只作显式废弃别名带出。
            frame = unified_messages.ws_message_frame(
                conn, row, uid=(target_uid or ""),
                extra={"dm": True, "to": to_label})
        finally:
            conn.close()
        _notify_participant(target_uid or "", frame)

    # ── POST /api/v1/conversations/{id}/receipts ─────────────
    def _post_receipt(self, conversation_id, body):
        return self._unified_request(self._do_post_receipt, conversation_id, body)

    def _do_post_receipt(self, conversation_id, body):
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            try:
                conn.execute("BEGIN IMMEDIATE")
                result = unified_messages.record_receipt(
                    conn, uid=account["uid"], conversation_id=conversation_id,
                    seq=body.get("seq"), state=str(body.get("state") or ""),
                    device_id=str(body.get("device_id") or ""))
                conn.commit()
            except unified_messages.MessageApiError:
                conn.rollback()
                raise
            except sqlite3.OperationalError as exc:
                conn.rollback()
                return self._db_write_conflict(exc, op="conversations:receipt")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()
        return self._send_json(result)

    # ═══════════════════════════════════════════════════════
    #  表情回应（设计 §七）：人手动加 / 取消
    #
    #  只写 `message_reactions` + `im_events`（kind=reaction）——
    #  不写 `flute_messages`、不占 `seq`、不进状态机。
    #  A2A 门禁：会话里没有人（两个参与者都是 agent）⇒ 一律拒绝，不写不推。
    # ═══════════════════════════════════════════════════════

    def _resolve_message_ref(self, conn, ref):
        """路径里的 `{msg_id}`：纯数字 ⇒ `flute_messages.id`；其它 ⇒ 客户端 ULID `msg_id`。

        两个都认的理由：设计 §7.3 的接口写的是 `{msg_id}`（表里的行号），而网页端
        手里只有 ULID（气泡的去重键）。只认一种就会逼前端多存一份映射。
        """
        text = str(ref or "").strip()
        if not text:
            return None
        if text.isdigit():
            return conn.execute(
                "SELECT * FROM flute_messages WHERE id = ?", (int(text),)).fetchone()
        return conn.execute(
            "SELECT * FROM flute_messages WHERE msg_id = ?", (text,)).fetchone()

    def _reaction_target(self, conn, account, ref):
        """校验目标消息：存在 → 在统一会话里 → 我是参与者 → 会话不是 A2A。"""
        row = self._resolve_message_ref(conn, ref)
        if row is None:
            raise unified_messages.NotFound("消息不存在", code="message_not_found")
        conversation_id = row["unified_conv_id"] or ""
        if not conversation_id:
            raise unified_messages.BadRequest(
                "这条消息不在统一会话里（老链路消息），暂不支持表情回应",
                code="reaction_not_supported")
        unified_messages.require_participant(conn, conversation_id, account["uid"])
        if reactions.is_a2a(conn, conversation_id):
            raise unified_messages.Forbidden(
                "A2A 会话不支持表情回应（表情只给人看）",
                code="a2a_not_supported")
        return row, conversation_id

    def _reaction_view(self, conn, row, uid) -> dict:
        row_id = int(row["id"])
        return {
            "msg_id": row["msg_id"] or "",
            "message_id": row_id,
            "seq": int(row["seq"]) if row["seq"] is not None else None,
            "reactions": reactions.for_messages(conn, [row_id], uid).get(row_id) or [],
        }

    def _post_message_reaction(self, ref, body):
        return self._unified_request(self._do_post_message_reaction, ref, body)

    def _do_post_message_reaction(self, ref, body):
        try:
            emoji = reactions.normalize_emoji(body.get("emoji"),
                                              source=reactions.SOURCE_USER)
        except reactions.InvalidEmoji as exc:
            raise unified_messages.BadRequest(str(exc), code="invalid_emoji")

        conn = get_connection()
        try:
            account = self._account_principal(conn)
            row, conversation_id = self._reaction_target(conn, account, ref)
            try:
                conn.execute("BEGIN IMMEDIATE")
                inserted = reactions.add(conn, msg_id=row["id"],
                                         uid=account["uid"], emoji=emoji)
                view = self._reaction_view(conn, row, account["uid"])
                conn.commit()
            except unified_messages.MessageApiError:
                conn.rollback()
                raise
            except sqlite3.OperationalError as exc:
                conn.rollback()
                return self._db_write_conflict(exc, op="messages:reaction:add")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

        # 幂等：同一个人对同一条消息的同一种表情再加一次 ⇒ 不重复发事件（不刷屏）
        if inserted:
            _append_reaction_events([reactions.event_item(
                message_id=row["id"], client_msg_id=row["msg_id"],
                seq=row["seq"], conversation_id=conversation_id,
                emoji=emoji, source=reactions.SOURCE_USER, action="add")])
        payload = {"ok": True, "action": "add" if inserted else "noop"}
        payload.update(view)
        return self._send_json(payload)

    def _delete_message_reaction(self, ref, emoji):
        return self._unified_request(self._do_delete_message_reaction, ref, emoji)

    def _do_delete_message_reaction(self, ref, emoji):
        try:
            emoji = reactions.normalize_emoji(emoji, source=reactions.SOURCE_USER)
        except reactions.InvalidEmoji as exc:
            raise unified_messages.BadRequest(str(exc), code="invalid_emoji")

        conn = get_connection()
        try:
            account = self._account_principal(conn)
            row, conversation_id = self._reaction_target(conn, account, ref)
            try:
                conn.execute("BEGIN IMMEDIATE")
                removed = reactions.remove(conn, msg_id=row["id"],
                                           uid=account["uid"], emoji=emoji)
                view = self._reaction_view(conn, row, account["uid"])
                conn.commit()
            except unified_messages.MessageApiError:
                conn.rollback()
                raise
            except sqlite3.OperationalError as exc:
                conn.rollback()
                return self._db_write_conflict(exc, op="messages:reaction:remove")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

        if removed:
            _append_reaction_events([reactions.event_item(
                message_id=row["id"], client_msg_id=row["msg_id"],
                seq=row["seq"], conversation_id=conversation_id,
                emoji=emoji, source=reactions.SOURCE_USER, action="remove")])
        payload = {"ok": True, "action": "remove" if removed else "noop"}
        payload.update(view)
        return self._send_json(payload)

    # ── GET /api/v1/me ───────────────────────────────────────
    def _get_me(self):
        return self._unified_request(self._do_get_me)

    def _do_get_me(self):
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            return self._send_json(unified_messages.account_payload(account))
        finally:
            conn.close()

    # ── GET /api/v1/conversations ────────────────────────────
    def _list_my_conversations(self, qs):
        return self._unified_request(self._do_list_my_conversations, qs)

    def _do_list_my_conversations(self, qs):
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            items = unified_messages.list_conversations(conn, account["uid"])
            return self._send_json({"uid": account["uid"], "count": len(items),
                                    "conversations": items})
        finally:
            conn.close()

    def _get_my_conversation(self, conversation_id):
        return self._unified_request(self._do_get_my_conversation, conversation_id)

    def _do_get_my_conversation(self, conversation_id):
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            return self._send_json(unified_messages.get_conversation(
                conn, account["uid"], conversation_id))
        finally:
            conn.close()

    # ── GET /api/v1/conversations/{id}/messages ──────────────
    def _get_conversation_messages(self, conversation_id, qs):
        return self._unified_request(self._do_get_conversation_messages,
                                     conversation_id, qs)

    #: HTTP 拉取（网页端没有 WS 设备时唯一的收件路径）用的默认设备 id
    _HTTP_PULL_DEVICE = "http-pull"

    def _ack_http_pull(self, uid, conversation_id, messages) -> int:
        """HTTP 拉取即「收到」：把对端消息里最大的 seq 记成账号级 delivered。

        🔴 为什么这步必须落在读接口里：网页端**不挂 WS**（只有 SSE ＋ 3 秒轮询），
        所以 `_ws_replay_pending_deliveries()` 永远等不到它。没有这一步，
        发给人的消息在 `pending_deliveries` 里一直躺着、`attempts` 恒为 0，
        直到巡检按 TTL 归档成 `expired` —— 正是「静默积压」的另一半。

        语义与 WS 补发同源（`note_device_delivery` 是唯一写口）：拿到手 = delivered，
        设备游标随之推进，队列里 seq 之前的一并出队。返回推进到的 seq（0 = 没动）。
        """
        if not uid or not conversation_id:
            return 0
        max_seq = 0
        for msg in messages or []:
            try:
                seq = int(msg.get("seq") or 0)
            except (TypeError, ValueError):
                continue
            if seq > max_seq:
                max_seq = seq
        if max_seq <= 0:
            return 0
        device_id = (str(self.headers.get("X-Flute-Device") or "").strip()[:64]
                     or self._HTTP_PULL_DEVICE)
        conn = get_connection()
        receipts = []
        try:
            unified_delivery.note_device_delivery(
                conn, uid=uid, device_id=device_id,
                conversation_id=conversation_id, seq=max_seq, state="delivered")
            pending_ids = [r["id"] for r in conn.execute(
                "SELECT id FROM flute_messages"
                " WHERE unified_conv_id = ? AND seq IS NOT NULL AND seq <= ?"
                " AND delivery_status = 'pending' AND sender_uid != ?",
                (conversation_id, max_seq, uid)).fetchall()]
            conn.execute(
                "UPDATE flute_messages SET delivery_status = 'delivered'"
                " WHERE unified_conv_id = ? AND seq IS NOT NULL AND seq <= ?"
                " AND delivery_status = 'pending' AND sender_uid != ?",
                (conversation_id, max_seq, uid))
            # 表情回执（设计 §7.4）：只对人发的消息插 👀（`add_receipts` 里判发送方）
            if pending_ids:
                receipts = reactions.add_receipts(conn, pending_ids)
            conn.commit()
        except sqlite3.OperationalError as exc:
            # 读接口不得因为「记账」失败而改口成读失败（降级一行 WARN）
            conn.rollback()
            _ws_log(f"[flute][WARN] http pull ack degraded "
                    f"(uid={uid} conv={conversation_id}): {exc}")
            return 0
        except Exception as exc:                    # pragma: no cover - 记账降级
            conn.rollback()
            _ws_log(f"[flute][WARN] http pull ack failed "
                    f"(uid={uid} conv={conversation_id}): {type(exc).__name__}: {exc}")
            return 0
        finally:
            conn.close()
        _append_reaction_events(receipts)
        return max_seq

    def _do_get_conversation_messages(self, conversation_id, qs):
        # 两个游标互斥（上滑翻旧 / 断线补新）：**给没给**比「值是多少」重要 ——
        # after_seq 缺省 0 与显式 0 同义，before_seq 缺省则不参与。
        after_raw = qs.get("after_seq")
        before_raw = qs.get("before_seq")
        after_seq = after_raw[0] if after_raw else None
        before_seq = before_raw[0] if before_raw else None
        limit = (qs.get("limit") or [str(unified_messages.DEFAULT_PAGE_LIMIT)])[0]
        conn = get_connection()
        expired = []
        try:
            account = self._account_principal(conn)
            # TTL 兜底（设计 §7.4）：10 分钟没等到智能体回复 ⇒ 👀 撤掉。
            # 读路径上顺手做一次，保证「刷新页面」看到的就是真源状态。
            expired = reactions.prune_expired(conn)
            payload = unified_messages.list_messages(
                conn, account["uid"], conversation_id,
                after_seq=after_seq, before_seq=before_seq, limit=limit)
            if expired:
                conn.commit()
        finally:
            conn.close()
        _append_reaction_events(expired)
        # 拉到了 = 收到了：推进设备游标 + 出队（细节见 _ack_http_pull）
        self._ack_http_pull(account["uid"], conversation_id,
                            payload.get("messages") or [])
        return self._send_json(payload)

    # ═══════════════════════════════════════════════════════
    #  事件账本（P0-A）：增量读 + SSE 流（设计 §八）
    # ═══════════════════════════════════════════════════════

    #: SSE 心跳间隔（秒）。注释行 `: ping` —— 不是事件，只是让「连接还活着」
    #: 在代理 / 客户端两侧都可观测（反代默认 60s 断空闲连接）。
    _SSE_PING_SECONDS = 15.0

    #: 等新事件的轮询粒度（秒）。**不是**心跳间隔：它决定「客户端拔线后多久发现」。
    #: 断开靠 `_peer_gone()`（对端 EOF）判定 —— 只在写的时候才发现会有最长一个
    #: 心跳周期的迟滞（订阅对象多挂 15s），本卡要求「不泄漏」，所以按 0.5s 粒度探活。
    _SSE_POLL_SECONDS = 0.5

    def _peer_gone(self) -> bool:
        """对端是否已断开（非阻塞 peek：读到 EOF 才算断开）。

        只认 `recv(MSG_PEEK) == b""`（FIN）：SSE 是一条单向流，客户端**不该**再
        发数据；万一收到数据也不当断开（宁可多等一轮，也不误杀）。
        """
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
        except (OSError, ValueError):
            return True
        if not readable:
            return False
        try:
            return self.connection.recv(1, socket.MSG_PEEK) == b""
        except (BlockingIOError, InterruptedError):
            return False
        except OSError:
            return True

    def _emit_im_event(self, message_id) -> None:
        """消息**落库并 commit 之后**写一条 `kind=message` 事件。

        🔴 失败只降级（一行 WARN）：事件账本是「过程面」，不能因为记过程失败
        就把「消息已落库」的结果改口成失败（那会诱使调用方重发出重复消息）。
        """
        try:
            event_id = im_events.record_message_event(message_id)
        except Exception as exc:  # noqa: BLE001 - 过程面失败不得影响内容面
            _ws_log(f"[flute][WARN] im event append failed: "
                    f"message_id={message_id} {type(exc).__name__}: {exc}")
            return
        if event_id:
            _flute_debug(f"[flute][debug] im event: id={event_id} kind=message "
                         f"message_id={message_id}")

    def _require_conversation_participant(self, conn, conversation_id: str) -> dict:
        """事件面鉴权（与 `/messages` **同一口径**，不另造一套）。

        无凭据 / 凭据无效 ⇒ 401；不是这条会话的两个参与者 ⇒ 404（与
        `unified_messages.require_participant` 一致：会话 id 不该成为探针，
        「不存在」与「无权」不区分）。人或 agent 的凭据都行。
        """
        account = self._account_principal(conn)
        unified_messages.require_participant(conn, conversation_id, account["uid"])
        return account

    # ── POST /api/v1/conversations/{id}/progress ──────────────
    #  工具进度（设计 §3.2 / §3.3）：只写事件账本 —— 不写 flute_messages、
    #  不占 seq、不进状态机；A2A 会话一律 204 且不落库。
    def _post_conversation_progress(self, conversation_id, body):
        return self._unified_request(self._do_post_conversation_progress,
                                     conversation_id, body)

    def _do_post_conversation_progress(self, conversation_id, body):
        """上报一条 `agent_progress`。

        顺序就是纪律：
          1. **凭据 ⇒ 账号**（`_account_principal`，与发消息同一套 token 校验）
          2. **会话存在 ⇒ 404**；参与者判定失败 ⇒ 403（卡片硬要求）
          3. **形状校验 + 截断**（落库前完成，账本里不留长文）
          4. **人类门禁**：除上报方之外没有真人 ⇒ 204，一个字都不写
          5. 只 `append_event`（events.db），消息面完全不动
        """
        conn = get_connection()
        try:
            account = self._account_principal(conn)
            row = unified_messages.require_conversation(conn, conversation_id)
            if account["uid"] not in unified_messages.participants(row):
                raise unified_messages.Forbidden(
                    "不是这条会话的参与者，不能上报进度",
                    code="not_participant")
            try:
                payload = agent_progress.normalize(
                    body.get("tool"), body.get("state"),
                    body.get("summary"), body.get("turn_id"))
            except agent_progress.InvalidProgress as exc:
                raise unified_messages.BadRequest(str(exc), code="invalid_progress")
        finally:
            conn.close()

        # 门禁 + 落库都在 `agent_progress.record()`：除上报方之外没有真人
        # ⇒ 返回 0（一个字都不写）。events.db 自己开连接，且在 flute.db 关闭
        # 之后写，避免两把写锁叠加。
        progress_conn = get_connection()
        try:
            event_id = agent_progress.record(
                progress_conn, row, account["uid"], payload)
        finally:
            progress_conn.close()
        if not event_id:      # A2A / 门禁收紧：成功但无事可记
            return self._send_no_content()
        return self._send_json({
            "ok": True,
            "conversation_id": row["conversation_id"],
            "event_id": event_id,
            "progress": payload,
        })

    # ═══════════════════════════════════════════════════════════
    #  授权对象（设计 approval.md §11）—— 申请 / 待办 / 决策
    #
    #  三条纪律（设计 §11.1）：
    #    1. 落库在 `approvals` 表 —— **不写 `flute_messages`、不占 `seq`**；
    #    2. 状态变化只发**新事件**（`approval_request` / `approval_resolved`）；
    #    3. 决策结果走**控制帧**（`{"type":"approval_result"}`）推给申请方 agent，
    #       不进消息流、不占 seq（`_mark_delivered` 对无 id / 无会话帧直接跳过）。
    # ═══════════════════════════════════════════════════════════
    def _approval_actor(self, conn, conversation_id: str) -> tuple:
        """凭据 ⇒（账号, 会话行, kind）。非参与者一律 404（会话 id 不做探针）。"""
        account = self._account_principal(conn)
        row = unified_messages.require_conversation(conn, conversation_id)
        if account["uid"] not in unified_messages.participants(row):
            raise unified_messages.NotFound(
                f"会话 '{conversation_id}' 不存在", code="conversation_not_found")
        kind = (account["kind"] or "").strip().lower()
        return account, row, kind

    def _append_approval_event(self, kind: str, approval: dict) -> None:
        """（保留为薄包装：事件口径只在模块级 `_append_approval_event` 一处）"""
        return _append_approval_event(kind, approval)

    def _push_approval_result(self, approval: dict) -> int:
        """（保留为薄包装：控制帧口径只在模块级 `_push_approval_result` 一处）"""
        return _push_approval_result(approval)

    # ── POST /api/v1/conversations/{id}/approvals ──────────────
    def _post_conversation_approval(self, conversation_id, body):
        return self._unified_request(self._do_post_conversation_approval,
                                     conversation_id, body)

    def _do_post_conversation_approval(self, conversation_id, body):
        """agent 申请一次授权 ⇒ `201 {approval_id, expires_at}`。"""
        conn = get_connection()
        try:
            account, _conv, kind = self._approval_actor(conn, conversation_id)
            if kind != "agent":
                raise unified_messages.Forbidden(
                    "只有智能体可以申请授权（人类直接决策）", code="not_agent")
            try:
                conn.execute("BEGIN IMMEDIATE")
                approval = approvals.create(
                    conn, conversation_id=conversation_id, agent_uid=account["uid"],
                    title=body.get("title"), body=body.get("body"),
                    actions=body.get("actions"))
                conn.commit()
            except unified_messages.MessageApiError:
                conn.rollback()
                raise
            except sqlite3.OperationalError as exc:
                conn.rollback()
                return self._db_write_conflict(exc, op="approvals:request")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

        self._append_approval_event("approval_request", approval)
        return self._send_json({
            "approval_id": approval["approval_id"],
            "conversation_id": approval["conversation_id"],
            "status": approval["status"],
            "expires_at": approval["expires_at"],
        }, 201)

    # ── GET /api/v1/conversations/{id}/approvals?status=pending ──
    def _list_conversation_approvals(self, conversation_id, qs):
        return self._unified_request(self._do_list_conversation_approvals,
                                     conversation_id, qs)

    def _do_list_conversation_approvals(self, conversation_id, qs):
        """参与者（人 / agent 都行）读该会话的授权；`status` 可选过滤。"""
        status = (qs.get("status") or [""])[0]
        conn = get_connection()
        try:
            account, _conv, _kind = self._approval_actor(conn, conversation_id)
            items = approvals.list_for_conversation(conn, conversation_id, status)
        finally:
            conn.close()
        return self._send_json({
            "conversation_id": conversation_id,
            "viewer_uid": account["uid"],
            "status": status,
            "count": len(items),
            "approvals": items,
        })

    # ── POST /api/v1/conversations/{id}/approvals/{aid}/resolve ──
    def _post_approval_resolve(self, conversation_id, approval_id, body):
        return self._unified_request(self._do_post_approval_resolve,
                                     conversation_id, approval_id, body)

    def _do_post_approval_resolve(self, conversation_id, approval_id, body):
        """human 决策 ⇒ `200`；重复决策 409；已过期 410 且落 `status=expired`。

        🔴 过期是**要落库的状态变化**（＋一条事件 ＋一帧控制消息），所以先写库
        提交、再按 `outcome` 决定响应 —— 先抛再回滚会让这次过期白判。
        """
        conn = get_connection()
        try:
            account, _conv, kind = self._approval_actor(conn, conversation_id)
            if kind != "human":
                raise unified_messages.Forbidden(
                    "只有人类参与者可以决策授权（智能体只能申请）", code="not_human")
            try:
                conn.execute("BEGIN IMMEDIATE")
                result = approvals.resolve(
                    conn, conversation_id=conversation_id,
                    approval_id=approval_id, uid=account["uid"],
                    choice=body.get("choice"))
                conn.commit()
            except sqlite3.OperationalError as exc:
                conn.rollback()
                return self._db_write_conflict(exc, op="approvals:resolve")
            except BaseException:
                conn.rollback()
                raise
        finally:
            conn.close()

        outcome = result["outcome"]
        approval = result["approval"]
        if outcome == "not_found":
            raise unified_messages.NotFound(
                f"授权 '{approval_id}' 不存在", code="approval_not_found")
        if outcome == "conflict":
            raise unified_messages.Conflict(
                f"授权已决策（status={approval['status']}），不可重复决策",
                code="already_decided",
                extra={"status": approval["status"],
                       "choice": approval["choice"],
                       "decided_by": approval["decided_by"]})
        if outcome == "invalid_choice":
            raise unified_messages.BadRequest(
                f"choice 不在申请时的 actions 里（可选："
                f"{' / '.join(result.get('allowed') or [])}）",
                code="invalid_choice",
                extra={"allowed": result.get("allowed") or []})
        if outcome == "expired":
            if result.get("changed"):
                self._append_approval_event("approval_resolved", approval)
                self._push_approval_result(approval)
            raise approvals.Gone(
                "授权已过期（fail-closed：超时按拒绝处理）",
                extra={"approval_id": approval["approval_id"],
                       "status": approval["status"]})

        self._append_approval_event("approval_resolved", approval)
        self._push_approval_result(approval)
        return self._send_json({
            "approval_id": approval["approval_id"],
            "conversation_id": approval["conversation_id"],
            "status": approval["status"],
            "choice": approval["choice"],
            "decided_by": approval["decided_by"],
            "decided_at": approval["decided_at"],
        })

    # ── GET /api/v1/conversations/{id}/events?after_id=&limit= ──
    def _get_conversation_events(self, conversation_id, qs):
        return self._unified_request(self._do_get_conversation_events,
                                     conversation_id, qs)

    def _do_get_conversation_events(self, conversation_id, qs):
        after_id = (qs.get("after_id") or ["0"])[0]
        limit = (qs.get("limit") or [str(im_events.DEFAULT_LIMIT)])[0]
        conn = get_connection()
        try:
            self._require_conversation_participant(conn, conversation_id)
        finally:
            conn.close()
        try:
            page = im_events.list_events(conversation_id,
                                        after_id=after_id, limit=limit)
        except im_events.BadEventCursor as exc:
            raise unified_messages.BadRequest(str(exc), code="invalid_after_id")
        return self._send_json({
            "conversation_id": page["conversation_id"],
            "after_id": page["after_id"],
            "events": page["events"],
            "has_more": page["has_more"],
        })

    # ── GET /api/v1/conversations/{id}/stream?after_id= ─────
    def _stream_conversation_events(self, conversation_id, qs):
        return self._unified_request(self._do_stream_conversation_events,
                                     conversation_id, qs)

    def _sse_write(self, event: dict) -> None:
        """一帧 SSE：`id:` / `event:` / `data:` + 空行。

        `data` 用 repr-free 的 JSON（`json.dumps` 会把换行转义成 `\\n` 两个字符）
        ⇒ 正文里带换行也不会把帧拆坏。
        """
        data = json.dumps(event.get("payload") or {}, ensure_ascii=False)
        frame = (f"id: {event['id']}\nevent: {event['kind']}\ndata: {data}\n\n")
        self.wfile.write(frame.encode("utf-8"))
        self.wfile.flush()

    def _do_stream_conversation_events(self, conversation_id, qs):
        """先补发 `after_id` 之后的历史事件，再持续推新事件（`text/event-stream`）。

        三条纪律：
          1. **鉴权在发头之前** —— 头一旦发出，失败就只能断流（客户端拿不到原因）。
          2. **先订阅、再补历史** —— 反序会漏掉「读完历史 → 订阅生效」之间写入的事件；
             订阅早了只会重复，重复由 `id <= last_id` 过滤掉。
          3. **断开必须退订**（`finally`）—— 否则订阅队列常驻 = 泄漏。
        """
        after_id = im_events.parse_cursor((qs.get("after_id") or ["0"])[0])
        conn = get_connection()
        try:
            self._require_conversation_participant(conn, conversation_id)
        finally:
            conn.close()

        sub = im_events.subscribe(conversation_id)
        last_id = after_id
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            # 反向代理（nginx）默认会攒满 buffer 再转发 ⇒ SSE 变成「一批一批到」。
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.flush()

            while True:                    # ① 补齐历史（分页，别一次拉太多）
                page = im_events.list_events(conversation_id, after_id=last_id,
                                            limit=im_events.MAX_LIMIT)
                for event in page["events"]:
                    if event["id"] <= last_id:
                        continue
                    self._sse_write(event)
                    last_id = event["id"]
                if not page["has_more"]:
                    break

            last_ping = time.time()
            while True:                    # ② 持续推新（顺带探活 + 心跳）
                try:
                    event = sub.get(timeout=self._SSE_POLL_SECONDS)
                except queue.Empty:
                    event = None
                if event is not None and event["id"] > last_id:
                    self._sse_write(event)   # 订阅早于历史补发 ⇒ 会重复，按 id 去重
                    last_id = event["id"]
                    last_ping = time.time()
                if self._peer_gone():
                    break                    # 对端已断开：立刻退订（不泄漏）
                if time.time() - last_ping >= self._SSE_PING_SECONDS:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    last_ping = time.time()
        except (BrokenPipeError, ConnectionResetError):
            pass                            # 客户端主动断开：正常收尾
        except OSError as exc:              # 套接字层其它错误（EPIPE / ECONNABORTED…）
            _flute_debug(f"[flute][debug] sse closed conv={conversation_id}: {exc}")
        finally:
            im_events.unsubscribe(conversation_id, sub)
            self.close_connection = True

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
                # v4.6 投递归属（加法）：重复投递也摊开会话状态（与点对点同一规则）
                dup_receipt = None
                if terminal_gate_mode() != "off":
                    dup_conv = prev["conversation_id"] or ""
                    dup_receipt = conversation_receipt(
                        conversation_state(_ic, dup_conv),
                        msg_type=msg_type, conversation_id=dup_conv,
                        msg_id=msg_id_raw)
                _ic.close()
                duplicate = {
                    "message_id": prev["message_id"],
                    "status": "duplicate",
                    "duplicate": True,
                    "channel_id": channel_id,
                    "conversation_id": prev["conversation_id"] or "",
                    "reason": "同一 msg_id 重复投递：只处理一次（返回首投的消息 id）",
                }
                if dup_receipt is not None:
                    duplicate["conversation"] = dup_receipt
                return self._send_json(duplicate, 200)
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
                _ws_out(f"[flute] type alignment: code={_acode} mode={align_mode} "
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
                conn, msg_type=msg_type, conversation_id=requested_conv,
                msg_id=msg_id_raw)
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
                _ws_out(f"[flute] terminal gate: code={term_code} mode={term_mode} "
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
                                                conversation_id=conversation_id,
                                                msg_id=msg_id_raw)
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
        # v5.0 身份双写：`sender` 可能还是老 agent_id ⇒ 解析到账号再落 `sender_uid`
        # （渠道消息没有单一收件方 ⇒ `target_uid` 留空；旧列保留不删）
        _sender_account, _ = accounts.resolve(sender or "")
        _sender_uid = _sender_account["uid"] if _sender_account else ""
        # DM channel → 接收方与 to_name 在**落库前**算好（旧实现是落库后 UPDATE 补写；
        # 终态值完全相同，只是少一次写）。3 段 dm: 与 5 段 dm: 两种历史形状都认。
        _peer_legacy = ""
        _peer_uid = ""
        for _peer in unified_model.dm_peer_ids(channel_id or ""):
            # 比对面要同时认 agent_id 与 uid：3 段 dm 里放的就是 uid，
            # 只比 sender（agent_id）会把「自己」当成收件方。
            if _peer in (sender, _sender_uid):
                continue
            _uid = _uid_of(conn, _peer)
            if _uid and _sender_uid and _uid == _sender_uid:
                continue
            _peer_legacy = _peer
            _peer_uid = _uid
            break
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

        # 落库与 seq 分配走**统一内核**（与新接口同一段代码）；旧接口只做适配。
        stored = unified_messages.insert_message(
            conn, channel_id=channel_id, sender_label=sender,
            target_label=_peer_legacy, sender_uid=_sender_uid,
            target_uid=_peer_uid,
            content=content, msg_type=msg_type, story_id=story_id, origin=origin,
            to_name=to_name, legacy_conversation_id=conversation_id,
            client_msg_id=None,          # 旧接口的幂等账本是 flute_idempotency
        )
        msg_id = stored["id"]

        row = conn.execute(
            "SELECT * FROM flute_messages WHERE id = ?", (msg_id,)
        ).fetchone()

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
                                        conversation_id=conversation_id,
                                        msg_id=msg_id_raw)
                   if term_mode != "off" else None)
        conn.commit()
        # WS 帧（唯一形状来源 = `message_payload()`，#11）：频道广播一次编码投多方
        # ⇒ 读者 uid 未知，传 `""`；`conversation` 是 v4.5 会话回执的旧调用点键
        # （显式废弃别名）。HTTP 201 响应体仍是既有行形状（下面 `msg_dict`），
        # 只有 WS 面切到统一 payload。
        _frame = unified_messages.ws_message_frame(
            conn, row,
            extra=({"conversation": receipt} if receipt is not None else None))
        conn.close()

        msg_dict = dict(row)
        msg_dict["type"] = msg_type  # v2.3
        if receipt is not None:
            msg_dict["conversation"] = receipt   # v4.5 会话回执（加法）

        # 事件账本（P0-A）：频道接口落库的消息也要进事件面。
        # 🔴 智能体的回包走的正是本接口（`POST /channels/dm:{a}:{b}/messages`）——
        # 少了这一行，网页端 SSE 只看得到「人发的」，agent 的回包永远不出现；
        # 页面不刷新就永远「没回复」，而 DB 里其实已经落库。
        self._emit_im_event(msg_id)
        # 表情回执撤回（设计 §7.4）：这条是对端智能体的新消息 ⇒ 之前的 👀 消失
        _append_reaction_events(stored.get("receipts_cleared"))

        _notify_channel(channel_id, _frame)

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
#  v4.6 连接层可靠性（P0 · 设计依据 docs/design/message-reliability.md 附录）
#  「投递链路可靠性修复要求」：F1 队列常驻 / F2 失败不静默 / F3 心跳排查 / F4 双向健康检查
#  v4.7 投递语义（P1）追加：F5 补投时效（超时归档 expired）/ F6 待投堆积告警
#
#  本段全部是**加法**：既有投递路径（_delayed_worker → _ws_notify_agent → 队列 →
#  泵 → _mark_delivered）与既有补投逻辑（_ws_replay_pending）逐字未改。
#  新增能力逐项可摘除（环境变量，默认开）：
#    FLUTE_WS_QUEUE_RESIDENT=0  摘除 F1（回到「找不到队列即丢」的接线前行为）
#    FLUTE_WS_PUSH_ALERT=0      摘除 F2 告警留痕（日志仍会打一条 WARN）
#    FLUTE_WS_ALERT_DEDUP=0     摘除 F2 收口「失联期日志去重」（每次投递都打一行）
#    FLUTE_WS_IDLE_PING=1       恢复「泵内每 30s 手动 ping」（库自带 keepalive 已足够）
#    FLUTE_WS_PING_INTERVAL / FLUTE_WS_PING_TIMEOUT  心跳间隔／超时阈值（秒）
#    FLUTE_WS_REPLAY_TTL_HOURS=0   摘除 F5（待投一律补投，回到接线前行为）
#    FLUTE_WS_BACKLOG_MAX_AGE / _MAX_COUNT  堆积判据（秒／条；任一为 0 ⇒ 该判据摘除，
#                                 两者同时为 0 ⇒ 整层摘除）
# ═══════════════════════════════════════════════════════

#: F1 队列随 agent 常驻（不随连接销毁）
_WS_QUEUE_RESIDENT = os.environ.get("FLUTE_WS_QUEUE_RESIDENT", "1") != "0"
#: F2 推送失败／无连接 ⇒ 告警留痕（ERROR 级日志 + flute_connection_alerts 落库）
_WS_PUSH_ALERT = os.environ.get("FLUTE_WS_PUSH_ALERT", "1") != "0"
#: F3 心跳参数：库自带 keepalive（双侧对称、阈值宽松，避免「无故判死」）
#:   旧接线前行为 = 库默认 ping_interval=20 / ping_timeout=20（超时过紧：
#:   客户端事件循环被回调占住 >20s 就会被服务端判死）。
_WS_PING_INTERVAL = float(os.environ.get("FLUTE_WS_PING_INTERVAL", "30"))
_WS_PING_TIMEOUT = float(os.environ.get("FLUTE_WS_PING_TIMEOUT", "90"))
#: F3 泵内手动 ping：库已自带 keepalive，双份 ping 只增加对端回 pong 压力 → 默认关
_WS_IDLE_PING = os.environ.get("FLUTE_WS_IDLE_PING", "0") != "0"
#: v4.6 F1：泵内取队列的轮询间隔（秒）。投递延迟上限 = 该值。
_WS_PUMP_POLL = float(os.environ.get("FLUTE_WS_PUMP_POLL", "0.1"))

#: v4.7 F5 补投时效（小时）：待投消息超过该年龄 ⇒ **不再补投**，改归档为 `expired`。
#:   <= 0 ⇒ 整层摘除（回到接线前行为：待投一律补投）。
#:   ⚠️ 阈值设太短会误伤正常慢速会话 —— 设计定默认 1 小时，先观察。
_WS_REPLAY_TTL_HOURS = float(os.environ.get("FLUTE_WS_REPLAY_TTL_HOURS", "1"))
#: v4.7 F6 待投堆积判据：滞留超过该秒数 **或** 条数超过 _WS_BACKLOG_MAX_COUNT ⇒ 告警。
#:   任一为 0 ⇒ 该判据摘除；两者同时为 0 ⇒ 整层摘除。
_WS_BACKLOG_MAX_AGE = float(os.environ.get("FLUTE_WS_BACKLOG_MAX_AGE", "1800"))
_WS_BACKLOG_MAX_COUNT = int(os.environ.get("FLUTE_WS_BACKLOG_MAX_COUNT", "5"))
#: v4.7 F6 巡检周期（秒）/ 同 agent 告警冷却（秒，避免每轮巡检重复刷同一条堆积）
_WS_BACKLOG_SWEEP_INTERVAL = float(os.environ.get("FLUTE_WS_BACKLOG_SWEEP_INTERVAL", "60"))
_WS_BACKLOG_ALERT_COOLDOWN = float(os.environ.get("FLUTE_WS_BACKLOG_ALERT_COOLDOWN", "1800"))

#: F4 双向健康检查事件名（客户端发 ping，服务端回 pong；老客户端不发 → 行为不变）
WS_PING_EVENT = "ping"
WS_PONG_EVENT = "pong"
#: F4 connected 帧里广播的连接层能力（**不进协议指纹**：指纹由 spec 真源算，见 protocol_spec）
CONNECTION_HEALTH_CAPABILITY = {
    "ping_event": WS_PING_EVENT,
    "pong_event": WS_PONG_EVENT,
    "ping_interval": _WS_PING_INTERVAL,
    "ping_timeout": _WS_PING_TIMEOUT,
    "queue_resident": _WS_QUEUE_RESIDENT,
}

#: 常驻队列最大深度（与接线前的 per-connection 队列同值，行为对齐）
_WS_QUEUE_MAXSIZE = 500

# ── v5.1 P2 多设备（设计 §6：一个账号可多设备同时在线的落地形态）──────────
#
#   _ws_connections[uid][device_id] = websocket     ← 设计 §6 的形状
#
# 兼容面：**老适配器（Hermes / Shepherd）握手不带 device_id**，服务端给它分配
# `legacy-<agent_id>` 这个**固定**设备 id —— 于是「该账号只保留一条连接」的
# 老行为逐字不变（同 device_id 重连 ⇒ 顶掉旧连接），日志/告警/`/connections`
# 的口径也仍然是 agent_id。
_ws_connections: dict[str, dict[str, "websockets.WebSocketServerProtocol"]] = {}
#: `(uid, device_id)` ⇒ {agent_id, legacy, connected_at}（断连后保留：队列常驻、
#: `/connections` 仍要能看见这台设备压着几条待投）
_ws_device_meta: dict[tuple, dict] = {}
#: 每 **设备** 私有投递队列 —— **常驻**：不随连接销毁（F1）。
#: 一个账号多台设备各有一条队列：fanout 投递，谁也不抢谁的消息。
_ws_device_queues: dict[tuple, "queue.Queue"] = {}
#: 兼容面：agent_id ⇒ 它的 legacy 设备队列（`/connections` 的 `queue_resident`
#: / `queue_depth` 与老剪枝逻辑都还按 agent_id 读它）
_ws_queues_by_agent: dict[str, "queue.Queue"] = {}
#: agent_id / uid ⇒ uid 的解析缓存（别名表是追加式的，一个 id 只绑定一个 uid）
_ws_uid_cache: dict[str, str] = {}
#: legacy 设备 id 前缀（不带 device_id 的老适配器）
LEGACY_DEVICE_PREFIX = "legacy-"
#: device_id 形状：字母数字 + `_.:@-`，1–64 位（它是键，不是地址，不猜语义）
_WS_DEVICE_ID_RE = re.compile(r"^[0-9A-Za-z_.:@-]{1,64}$")
#: 现代设备连接后等 `sync` 帧的宽限（秒）：等到了先补发再转实时；等不到就
#: 只补持久队列后照常转实时（不给客户端无限期挂起的理由）。
_WS_SYNC_WAIT = float(os.environ.get("FLUTE_WS_SYNC_WAIT", "1.0"))
#: 客户端 → 服务端的两种新帧（加法：老客户端从不发，行为不变）
WS_SYNC_TYPE = "sync"
WS_RECEIPT_TYPE = "receipt"
#: 服务端 → 客户端的补充帧（只在客户端先发了 sync / receipt 之后才出现）
WS_SYNC_COMPLETE_EVENT = "sync_complete"
WS_RECEIPT_ACK_EVENT = "receipt_ack"

#: 最近一次「本 agent 有活动连接」的证明（连接建立 / 收到客户端 ping）
_ws_last_seen: dict[str, float] = {}
_ws_alert_lock = threading.Lock()
#: v4.7 F6：堆积告警冷却表（agent_id → 上次告警时刻）；pending 清零后自动解除
_ws_backlog_alerted: dict = {}
#: v4.7 F6：巡检线程停止闸（进程退出/测试收尾用）
_ws_backlog_stop = threading.Event()

#: v4.8 F2 收口：`no_connection` 的**失联期去重**。
#:   设计依据 docs/design/message-reliability.md 附录「投递链路可靠性修复要求」
#:   六、收口 C1（失联期告警去重）——失联期间**每条**待投消息都打一行 ERROR
#:   会把日志刷成同一个 agent 的复读机；但「首次必须看得见」不能丢。
#:   故只收敛**日志**：同一 agent 在同一次失联期内**只打第一行**
#:   （含那条 NO QUEUE 告警行），DB（连接层告警表）仍**逐条**
#:   记账 ⇒ 对账能力不丢。
#:   失联期 = 从「首次发现无活动连接」到「重新武装」之间；重新武装 =
#:   重连成功（_ws_handler 登记连接）**或** 投递成功（泵内标记 delivered）。
#:   FLUTE_WS_ALERT_DEDUP=0 ⇒ 摘除本层（每次投递都打一行，回到接线后的行为）。
_WS_ALERT_DEDUP = os.environ.get("FLUTE_WS_ALERT_DEDUP", "1") != "0"
#: 处于「本次失联已打过第一行」状态的 agent 集合
_ws_no_conn_alerted: set = set()

#: v4.9 日志规范：**debug 级（流水驱动）日志开关**。
#:   规范依据 docs/delivery-reliability.md §六「日志约定」——
#:   日志应当**事件驱动**（出错／状态变化才打），而非**流水驱动**
#:   （每条投递、每次队列长度变化都打 ⇒ 生产会刷屏）。
#:   流水级行一律走 `_flute_debug()`，**默认关**；需要排查时
#:   `FLUTE_LOG_DEBUG=1` 打开（不影响投递逻辑，只影响这几行是否落 journal）。
_FLUTE_LOG_DEBUG = os.environ.get("FLUTE_LOG_DEBUG", "0") not in ("0", "", "false", "False")


def _ws_log(line: str) -> None:
    """连接生命周期日志：stderr + 立即 flush（stdout 在 systemd 下块缓冲，
    接线前 `print("[flute] WS connected…")` 在 journal 里根本看不到 —— 见 F3 排查）。

    前缀规范（v4.9 统一，见 docs/delivery-reliability.md §六）：
      * `[flute]`         —— 信息级：生命周期、正常状态变化
      * `[flute][WARN]`   —— 告警级：异常但可继续（连接不可用／队列满／落库失败）
      * `[flute][ERROR]`  —— 严重级：连接层异常，且已落审计表（F2）
      * `[flute][debug]`  —— 流水级：**默认关**（`FLUTE_LOG_DEBUG=1` 打开）
    """
    import sys as _sys
    _sys.stderr.write(line.rstrip("\n") + "\n")
    _sys.stderr.flush()


def _ws_out(line: str) -> None:
    """进程信息日志出口（stdout）：**正文与换行用一次 write 写出** ＋ flush。

    判据（v4.9 增补 · 见 docs/delivery-reliability.md §六）：
      **不得依赖 `print()` 的行原子性 —— 一行 = 一笔 `write()`，无论 stdout 是否无缓冲。**
      `print()` 分两笔写（先正文、后结尾换行），两笔之间存在缝隙；而本服务 stdout
      与 stderr 共用同一个打开文件描述（fixture / systemd 均为 `stderr=STDOUT`），
      并发的 stderr 日志行（`_ws_log`）插进缝隙 ⇒ journal / server.log 里两行被拼成一行。
      **两种触发方式都要认**:
        * **无缓冲 stdout**（`PYTHONUNBUFFERED=1` 或 `-u` —— CI 与多数进程监管器的
          默认设置）—— 每行**必然**拆成两笔（实测：一个 1.4 万行日志里数十处撕裂）；
        * **块缓冲 stdout 且未开行缓冲** —— 整行先积在缓冲区里，缓冲满时才批量刷出，
          **刷点落在行中间**时同一行同样被拆（概率更低：撞上刷点才拆）。
      故不能拿 `reconfigure(line_buffering=True)`（本进程 main() 里有一处）替代本条：
      它只把**块缓冲**那一路转成「一行一笔」，对无缓冲的裸流**不生效**（实测无缓冲下
      仍是每行两笔），且只在 main() 之后生效 —— 判据必须由出口函数自己保证。
      单次 `write()` 对普通文件在同一个打开文件描述上是**原子**的（内核持文件位置锁），
      故本函数保证「一行 = 一笔 write」，与 `_ws_log` 同一纪律。server.py 内的 stdout
      日志一律走本函数，不再直接 `print()`。
    """
    import sys as _sys
    _sys.stdout.write(line.rstrip("\n") + "\n")
    _sys.stdout.flush()


def _flute_debug(line: str) -> None:
    """流水驱动日志（每 N 条一次的过程播报）：**默认不输出**。

    这些行对排查有价值（看清投递节奏、队列长度），但生产环境属于噪声 ——
    每次投递都打 ⇒ journal 被自己的进程刷屏，真正的事件（断开／队列满）
    反而被淹没。故一律收敛到本函数，由 `FLUTE_LOG_DEBUG` 开关控制。
    """
    if not _FLUTE_LOG_DEBUG:
        return
    _ws_log(line)


def _append_reaction_events(items) -> None:
    """把表情条目写成 `kind='reaction'` 事件（设计 §七 §7.5）。

    🔴 三条纪律：
      1. **只写事件表** —— 不写 `flute_messages`、不占 `seq`、不进状态机；
      2. **commit 之后调用** —— 事件面晚于内容面（反序会让客户端看到
         「表情来了但消息还没落库」）；
      3. **失败只降级** —— 记过程面失败不得把「消息已落库」的结果改口成失败。
    A2A 门禁在写入侧（`reactions.add` / `add_receipts` / `clear_receipts`）已经
    把关：agent ↔ agent 的会话根本不会产生条目，这里不必再判一次。
    """
    for item in items or []:
        conversation_id = (item or {}).get("conversation_id") or ""
        if not conversation_id:
            continue
        try:
            event_id = im_events.append_event(
                conversation_id, "reaction", reactions.event_payload(item))
        except Exception as exc:                   # noqa: BLE001 - 过程面降级
            _ws_log(f"[flute][WARN] reaction event append failed: "
                    f"conv={conversation_id} msg={item.get('message_id')} "
                    f"{type(exc).__name__}: {exc}")
            continue
        _flute_debug(f"[flute][debug] im event: id={event_id} kind=reaction "
                     f"msg={item.get('message_id')} emoji={item.get('emoji')} "
                     f"action={item.get('action')}")


def _append_approval_event(kind: str, approval: dict) -> None:
    """写一条 `approval_request` / `approval_resolved`（**commit 之后**调用）。

    失败只降级（一行 WARN）：授权事实已经在 `approvals` 表里，事件账本是过程面，
    不能因为记过程失败就把「授权已落库 / 已决策」的结果改口成失败。
    """
    if not approval:
        return
    try:
        event_id = im_events.append_event(
            approval["conversation_id"], kind,
            approvals.event_payload(approval, kind=kind))
    except Exception as exc:                       # noqa: BLE001 - 过程面降级
        _ws_log(f"[flute][WARN] approval event append failed: "
                f"kind={kind} approval={approval.get('approval_id')} "
                f"{type(exc).__name__}: {exc}")
        return
    _flute_debug(f"[flute][debug] im event: id={event_id} kind={kind} "
                 f"approval={approval.get('approval_id')} "
                 f"status={approval.get('status')}")


def _push_approval_result(approval: dict) -> int:
    """把决策结果作为**控制帧**推给申请方 agent 的所有设备（不进消息流、不占 seq）。

    没有在线设备时静默返回 0 —— 真源在 `approvals` 表 + 事件账本，适配器重连后
    可以 `GET …/approvals?status=pending` 对账；控制帧只是「更快知道」的通道。
    """
    uid = (approval or {}).get("agent_uid") or ""
    if not uid:
        return 0
    return _ws_push_event(uid, approvals.result_frame(approval))


def _start_reaction_ttl_thread(interval: float = 30.0) -> threading.Thread:
    """守护线程：每 `interval` 秒撤掉超过 TTL 的 `system 👀`（设计 §7.4 兜底）。

    为什么要有线程而不只靠读路径懒清：网页端的实时通道是 SSE（不反复拉消息），
    智能体不回复时页面上那枚 👀 只能靠这里推 `reaction remove` 事件才会消失。
    """
    def _loop() -> None:
        while True:
            time.sleep(max(5.0, float(interval)))
            try:
                conn = get_connection()
                try:
                    expired = reactions.prune_expired(conn)
                    if expired:
                        conn.commit()
                finally:
                    conn.close()
                if expired:
                    _flute_debug(f"[flute][debug] receipt reaction TTL: "
                                 f"removed={len(expired)}")
                _append_reaction_events(expired)
            except Exception as exc:               # noqa: BLE001 - 巡检不得拖垮服务
                _ws_log(f"[flute][WARN] receipt reaction TTL failed: "
                        f"{type(exc).__name__}: {exc}")

    thread = threading.Thread(target=_loop, name="flute-reaction-ttl", daemon=True)
    thread.start()
    return thread


def _start_approval_sweep_thread(interval: "float | None" = None) -> threading.Thread:
    """守护线程：把到期未决策的授权推进到 `expired`（设计 approval.md §11.2）。

    fail-closed 的服务端落地（设计 §4.1）：超时 = 拒绝，**不默认放行**。
    每轮做三件事，顺序固定：先落库（`approvals.expire_due`），再写事件
    `approval_resolved(status=expired)`，最后推控制帧 `approval_result(status=expired)`
    给申请方 agent —— 与「人类决策」走同一条回传通道，适配器不需要两套逻辑。

    只播报**本轮真正推进**的行（`expire_due` 按 rowcount 过滤）：重启 / 重复巡检
    不会重复写事件、重复推帧。
    """
    span = approvals.sweep_interval_seconds() if interval is None else float(interval)

    def _loop() -> None:
        while True:
            time.sleep(max(1.0, float(span)))
            try:
                conn = get_connection()
                try:
                    expired = approvals.expire_due(conn)
                    conn.commit()
                finally:
                    conn.close()
            except Exception as exc:               # noqa: BLE001 - 巡检不得拖垮服务
                _ws_log(f"[flute][WARN] approval sweep failed: "
                        f"{type(exc).__name__}: {exc}")
                continue
            for approval in expired:
                _flute_debug(f"[flute][debug] approval expired: "
                             f"{approval['approval_id']}")
                _append_approval_event("approval_resolved", approval)
                _push_approval_result(approval)
            if expired:
                _ws_out(f"[flute] approval sweep: expired={len(expired)}")

    thread = threading.Thread(target=_loop, name="flute-approval-sweep", daemon=True)
    thread.start()
    return thread


def _ws_uid_for(agent_id: str) -> str:
    """传输键（agent_id / uid）⇒ 账号 uid。

    别名表是**追加式**的（一个 agent_id 只会绑定到同一个 uid），故缓存无 TTL；
    `accounts.uid_for_agent_id` 解析不到 ⇒ 原样返回（老库半迁移状态下
    「agent_id 自己就是键」，与接线前一致）。
    """
    key = (agent_id or "").strip()
    if not key:
        return ""
    with _ws_lock:
        hit = _ws_uid_cache.get(key)
    if hit:
        return hit
    try:
        uid = accounts.uid_for_agent_id(key) or key
    except Exception:                              # pragma: no cover - 查库失败按原样
        uid = key
    with _ws_lock:
        _ws_uid_cache[key] = uid
    return uid


def _ws_default_device_id(agent_id: str) -> str:
    """老客户端（不带 device_id）的**固定**设备 id —— 保证「一个账号一条连接」。"""
    return f"{LEGACY_DEVICE_PREFIX}{agent_id}"


def _ws_device_queue(uid: str, device_id: str) -> "queue.Queue":
    """取／建**设备**的常驻投递队列。**只建不删**：连接断开不影响它（F1）。"""
    key = (uid, device_id)
    with _ws_lock:
        q = _ws_device_queues.get(key)
        if q is None:
            q = queue.Queue(maxsize=_WS_QUEUE_MAXSIZE)
            _ws_device_queues[key] = q
        return q


def _ws_agent_queue(agent_id: str) -> "queue.Queue":
    """兼容面：取 agent 的 **legacy 设备**队列（老适配器不带 device_id）。

    行为与接线前逐字一致（队列常驻、按 agent_id 可查）；不同之处只在内部按
    `(uid, device_id)` 分桶 —— 于是同一账号的现代设备各有自己的队列。
    """
    uid = _ws_uid_for(agent_id)
    device_id = _ws_default_device_id(agent_id)
    q = _ws_device_queue(uid, device_id)
    with _ws_lock:
        _ws_queues_by_agent.setdefault(agent_id, q)
    return q


def _ws_register_device(uid: str, device_id: str, websocket, *, agent_id: str,
                        legacy: bool):
    """登记一条设备连接。返回被顶掉的旧连接（同 uid+device_id 重连时）。

    `legacy=True` ⇒ 该 agent 的队列同时登记进 `_ws_queues_by_agent`
    （`/connections` 的口径不变）。
    """
    with _ws_lock:
        bucket = _ws_connections.setdefault(uid, {})
        previous = bucket.get(device_id)
        bucket[device_id] = websocket
        _ws_device_meta[(uid, device_id)] = {
            "agent_id": agent_id, "legacy": bool(legacy),
            "connected_at": time.time(),
        }
        if agent_id:
            _ws_refcount[agent_id] = _ws_refcount.get(agent_id, 0) + 1
            _ws_last_seen[agent_id] = time.time()
        if legacy and agent_id:
            _ws_queues_by_agent.setdefault(
                agent_id, _ws_device_queues.get((uid, device_id))
                or _ws_agent_queue(agent_id))
        return previous


def _ws_unregister_device(uid: str, device_id: str, websocket):
    """摘连接（只摘自己，不误摘同 device_id 的新连接）。返回 (是否摘掉, 剩余数, agent_id)。"""
    with _ws_lock:
        bucket = _ws_connections.get(uid) or {}
        removed = bucket.get(device_id) is websocket
        if removed:
            bucket.pop(device_id, None)
        if not bucket:
            _ws_connections.pop(uid, None)
        meta = _ws_device_meta.get((uid, device_id)) or {}
        agent_id = meta.get("agent_id") or ""
        if removed and agent_id:
            _ws_refcount[agent_id] = max(0, _ws_refcount.get(agent_id, 1) - 1)
            if _ws_refcount[agent_id] == 0:
                _ws_refcount.pop(agent_id, None)
        remaining = _ws_refcount.get(agent_id, 0) if agent_id else 0
        return removed, remaining, agent_id


def _uid_of(conn, value: str) -> str:
    """标识 → uid。先查**统一账户表**（人也在里面），兜底老 `agent_accounts`。

    为什么不能只用 `accounts.resolve`：它查的是 `agent_accounts`（只有智能体），
    人类账号在 `accounts` 里 ⇒ 人的 uid 解析不到，dm 的参与者对就配不上，
    消息只能掉进 `cv_legacy`。
    """
    v = (value or "").strip()
    if not v:
        return ""
    row = conn.execute(
        "SELECT uid FROM accounts WHERE uid = ? OR handle = ?", (v, v)
    ).fetchone()
    if row:
        return row[0]
    acct, _ = accounts.resolve(v, conn=conn)
    return acct["uid"] if acct else ""


def _ws_live_devices(uid: str) -> dict:
    """该账号**此刻在线**的设备（`{device_id: websocket}`）。"""
    with _ws_lock:
        return dict(_ws_connections.get(uid) or {})


def _ws_known_devices(uid: str) -> list:
    """该账号**已知**的设备（含已断开、队列仍常驻的）：`[(device_id, queue, meta)]`。"""
    with _ws_lock:
        keys = [k for k in _ws_device_queues if k[0] == uid]
        items = [(device_id, _ws_device_queues[(uid, device_id)],
                  dict(_ws_device_meta.get((uid, device_id)) or {}))
                 for (_, device_id) in keys]
    return items


def _ws_connection_alive(agent_id: str) -> bool:
    """投递前检查连接状态（F1）：该账号**任一设备**在线 ⇒ 算在线。"""
    uid = _ws_uid_for(agent_id)
    with _ws_lock:
        return bool(_ws_connections.get(uid))


def _ws_outage_first_line(agent_id: str) -> bool:
    """v4.8 F2 收口：本次「失联期」是否为该 agent 的**第一行**。

    返回 True ⇒ 调用方照常打日志；返回 False ⇒ 本次失联已经打过第一行 ⇒ 收敛
    （返回 False 时**不再**重复打）。`_WS_ALERT_DEDUP=0`（摘除本层）恒返回 True。
    """
    if not _WS_ALERT_DEDUP:
        return True
    with _ws_alert_lock:
        if agent_id in _ws_no_conn_alerted:
            return False
        _ws_no_conn_alerted.add(agent_id)
        return True


def _ws_alert_rearm(agent_id: str) -> None:
    """结束该 agent 的「失联期」：下一次 no_connection 重新打第一行。

    触发点 = **重连成功**（_ws_handler 登记连接）或 **投递成功**（泵内标记 delivered）。
    """
    if not _WS_ALERT_DEDUP:
        return
    with _ws_alert_lock:
        _ws_no_conn_alerted.discard(agent_id)


def _ws_alert(event: str, agent_id: str, *, msg_id=None, detail: str = "",
              level: str = "ERROR", muted: bool = False) -> None:
    """F2：连接层异常 ⇒ ERROR 级日志 ＋ 审计落库（不得静默丢弃）。

    v4.8 F2 收口：`muted=True` ⇒ 只收敛**这一行日志**（同一 agent 同一失联期内的
    后续条目），DB 审计照旧**逐条**落账。
    """
    tag = "ERROR" if level == "ERROR" else "WARN"
    if not muted:
        _ws_log(f"[flute][{tag}] connection-layer {event}: agent={agent_id} "
                f"msg_id={msg_id if msg_id is not None else '-'} {detail}".rstrip())
    if not _WS_PUSH_ALERT:
        return
    try:
        record_connection_alert(event=event, agent_id=agent_id, detail=detail,
                                msg_id=msg_id, level=tag)
    except Exception as exc:  # pragma: no cover - 告警落库失败不影响投递
        _ws_log(f"[flute][WARN] connection-layer alert persist failed: {exc!r}")


def _ws_msg_id(msg_json: str):
    """从待投 JSON 里取 msg_id（告警用；取不到就 None，绝不抛）。"""
    try:
        return json.loads(msg_json).get("id")
    except Exception:
        return None


def _ws_msg_status(msg_json: str):
    """取待投 JSON 里那条消息**此刻**的 DB 投递状态（取不到 ⇒ None，绝不抛）。

    `_ws_prune_agent_queue` 判据的**单条版**：泵在每次投递前用它复核「这条是否
    仍欠收件方」。属于投递归属/去重的同一口径 —— 「DB 里已不是 pending ⇒ 已被
    别的路径（补投 / 送达 / 归档）处理过，队列里这份是残留」。
    """
    mid = _ws_msg_id(msg_json)
    if mid is None:
        return None
    try:
        conn = get_connection()
        try:
            row = conn.execute(
                "SELECT delivery_status FROM flute_messages WHERE id = ?", (mid,)
            ).fetchone()
        finally:
            conn.close()
        return row["delivery_status"] if row else None
    except Exception:  # pragma: no cover - 查询失败时保守按「未知」处理（不丢消息）
        return None


# ── v4.7 F5：补投的「时效判断」（加法，只在补投前加这一层） ──────────

def _ws_age_seconds(created_at) -> float | None:
    """DB 时间戳 ⇒ 已滞留秒数。取不到／解析不了 ⇒ None（调用方按「未知」保守处理）。"""
    if not created_at:
        return None
    text = str(created_at).strip().replace("T", " ")
    if "." in text:
        text = text.split(".", 1)[0]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            ts = time.mktime(time.strptime(text, fmt))
        except ValueError:
            continue
        return max(0.0, time.time() - ts)
    return None


# ── 待投归属的**唯一口径**（归属 ≡ 补投；docs/delivery-reliability.md §7.1） ──────
def _ws_pending_owed_to(channel_id: str, sender: str) -> list:
    """一条待投 DM **到底欠谁** —— 只欠**对端**（收件方），**不多算发送方**。

    channel 键由 `_send_message` 构造为 `dm:{min(a,b)}:{max(a,b)}`（两端排序，
    server.py:1761），故两端 agent_id 可由 `_dm_participants()` **精确解出**。

    旧口径用「`aid in channel_id` 子串命中」，有两个后果：
      * 把**发送方**也算成欠方 ⇒ 发送方重连**永远清不掉**这些条目（补投按
        `sender != aid` 排除自发）⇒ 观测面「队列不清空、oldest 随时间等比增长」；
      * 子串会误命中（`svc:a` 命中 `svc:a2`）。

    不变量（本卡的核心修复）：**归属口径 ≡ 补投口径** —— 本函数的结果与
    `_ws_replay_pending()` 的选取集**逐条同集**。于是「重连后按未确认
    （= pending）游标补投」一旦跑完，被归属的待投必然清零；观测到的 backlog
    就是**真欠此 agent** 的，不再有幻影。
    """
    participants = _dm_participants(channel_id)
    if not participants:
        return []
    return [p for p in participants if p != sender]


def _ws_inbound_cursor(agent_id: str) -> dict:
    """重连握手里的**未确认游标**（加法、**不进协议指纹**；docs/delivery-reliability.md §7.4）。

    游标 = 本 agent 入站的「已结清水位 ＋ 未确认清单」：
      * ``confirmed_max_id`` —— 已结清（delivered / replayed / expired）的**本条
        入站**消息里最大的 id，即游标水位；客户端据此知道水位之前无需再等。
      * ``unconfirmed_ids`` / ``unconfirmed_count`` —— 仍欠本 agent 的待投
        （与 ``_ws_replay_pending`` 选取集**同集**）。
      * ``oldest_unconfirmed_age_s`` —— 未确认清单里最老一条的滞留秒数。

    服务端补投 = 「投递游标之后的未确认」。把游标挂在既有 ``connected`` 帧的
    data 里（与 ``connection_health`` 同一加法套路，老客户端只读它认识的键，
    行为不变），使「重连握手携带未确认游标」可被客户端与运维**直接对账**。
    """
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT id, channel_id, sender, created_at, delivery_status"
            " FROM flute_messages").fetchall()
    finally:
        conn.close()
    unconfirmed: list = []
    oldest_age = None
    water = 0
    for r in rows:
        if agent_id not in _ws_pending_owed_to(r["channel_id"], r["sender"]):
            continue
        if r["delivery_status"] == "pending":
            unconfirmed.append(r["id"])
            age = _ws_age_seconds(r["created_at"])
            if age is not None and (oldest_age is None or age > oldest_age):
                oldest_age = age
        elif r["id"] > water:
            water = r["id"]
    return {
        "confirmed_max_id": water,
        "unconfirmed_ids": unconfirmed,
        "unconfirmed_count": len(unconfirmed),
        "oldest_unconfirmed_age_s": (round(oldest_age, 1)
                                     if oldest_age is not None else None),
    }


def _ws_split_replay_rows(rows):
    """F5：把待投行按**时效**分成 ``(fresh, expired_ids)``。

    - 超时（age > ``_WS_REPLAY_TTL_HOURS`` 小时）⇒ 进 ``expired_ids``（调用方归档，不补投）
    - 时效内、**或**时间戳解析不了 ⇒ 进 ``fresh``（**照常补投**，与接线前一致）
    - 开关摘除（``_WS_REPLAY_TTL_HOURS <= 0``）⇒ 全部 ``fresh``（这一层完全摘除）
    """
    if _WS_REPLAY_TTL_HOURS <= 0:
        return list(rows), []
    ttl = _WS_REPLAY_TTL_HOURS * 3600.0
    fresh, expired_ids = [], []
    for row in rows:
        age = _ws_age_seconds(row["created_at"])
        if age is not None and age > ttl:
            expired_ids.append(row["id"])
        else:
            fresh.append(row)
    return fresh, expired_ids


# ── v4.7 F6：待投堆积告警（周期巡检，把「静默堆积」变成可对账事件） ──

def _ws_backlog_snapshot(conn=None) -> dict:
    """按 agent 汇总「待投」点对点消息：``{agent_id: {count, oldest_age_s, oldest_msg_id}}``。

    通道键形态 ``dm:{a}:{b}``（两端 agent_id 自身含冒号），故由
    ``_dm_participants()`` 精确解出两端 —— **归属口径 ≡ 补投口径**
    （``_ws_pending_owed_to``），只算**真欠此 agent** 的待投；与 ``/connections``
    的 ``pending_dm`` 同一口径。
    """
    own = conn is None
    conn = conn or get_connection()
    try:
        rows = conn.execute(
            "SELECT id, channel_id, sender, created_at FROM flute_messages"
            " WHERE delivery_status = 'pending'").fetchall()
    finally:
        if own:
            conn.close()
    snap: dict = {}
    for row in rows:
        age = _ws_age_seconds(row["created_at"])
        for aid in _ws_pending_owed_to(row["channel_id"], row["sender"]):
            slot = snap.setdefault(aid, {"count": 0, "oldest_age_s": None,
                                         "oldest_msg_id": None})
            slot["count"] += 1
            if age is not None and (slot["oldest_age_s"] is None or age > slot["oldest_age_s"]):
                slot["oldest_age_s"] = age
                slot["oldest_msg_id"] = row["id"]
    return snap


def _ws_backlog_alert_once(conn=None) -> list:
    """F6 一轮巡检：滞留 > 阈值 **或** 条数 > 阈值 ⇒ 对命中 agent 告警一次。

    带**冷却**：同一 agent 在 ``_WS_BACKLOG_ALERT_COOLDOWN`` 内只报一次（否则每轮巡检
    都刷一条，反而淹没日志）；pending 清零后冷却自动解除，下次堆积能再报。
    返回本轮告警的 agent 列表（可对账）。
    """
    if _WS_BACKLOG_MAX_AGE <= 0 and _WS_BACKLOG_MAX_COUNT <= 0:
        return []                      # 整层摘除
    snap = _ws_backlog_snapshot(conn)
    now = time.time()
    fired: list = []
    for aid, slot in sorted(snap.items()):
        too_old = _WS_BACKLOG_MAX_AGE > 0 and (slot["oldest_age_s"] or 0.0) > _WS_BACKLOG_MAX_AGE
        too_many = _WS_BACKLOG_MAX_COUNT > 0 and slot["count"] > _WS_BACKLOG_MAX_COUNT
        if not (too_old or too_many):
            _ws_backlog_alerted.pop(aid, None)
            continue
        last = _ws_backlog_alerted.get(aid)
        if last is not None and (now - last) < _WS_BACKLOG_ALERT_COOLDOWN:
            continue
        _ws_backlog_alerted[aid] = now
        reasons = []
        if too_many:
            reasons.append(f"count={slot['count']}>{_WS_BACKLOG_MAX_COUNT}")
        if too_old:
            reasons.append(f"oldest={int(slot['oldest_age_s'])}s>{int(_WS_BACKLOG_MAX_AGE)}s")
        _ws_alert("pending_backlog", aid,
                  detail="pending DM backlog (" + ", ".join(reasons)
                         + ") - messages retained, awaiting reconnect/replay")
        fired.append(aid)
    return fired


def _ws_prune_orphan_pending(conn=None) -> int:
    """清掉「消息行已经不在」的待投行（孤儿）。

    什么时候会有孤儿：消息行被删/被归档掉、或者入队与落库不在同一事务里提交。
    孤儿永远不会被投递（JOIN 不到消息），也永远不会 `expired`（巡检只扫
    `flute_messages`），于是 `attempts` 恒 0 地躺在队列里 —— 只能靠定时清。

    「落库即入队」是入队侧口径；这是它的对偶账：**库里没有这条消息，队列里就不能
    还欠着它**。返回清掉的行数。
    """
    own = conn is None
    conn = conn or get_connection()
    try:
        removed = unified_delivery.prune_orphans(conn)
        if removed:
            conn.commit()
            _ws_log(f"[flute] pending sweep: {removed} orphan row(s) dropped "
                    f"(message row no longer exists)")
        return removed
    finally:
        if own:
            conn.close()


def _ws_expire_stale_pending(conn=None) -> list:
    """时效驱动的归档（docs/delivery-reliability.md §7.2）：把**过龄的待投**清出 backlog，使 `oldest` 有界。

    与 F5 同一判据（``_WS_REPLAY_TTL_HOURS``），但**改由巡检触发**，不再只由
    「收件人重连」触发。理由：F5 原来只在 ``_ws_replay_pending()`` 里跑，于是
    **收件人永不重连**时，待投既不投也不归档 ⇒ 真·无界滞留，`oldest` 随时间
    等比增长（实测生产：7 条待投对着一个从未连接的收件方，oldest
    ≈ 23.4 天且在涨）。F5 的意图是「超过时效不再补投」，归档**时机**只是实现
    细节 —— 巡检触发同样满足意图，且让 `oldest` 有界。

    ``_WS_REPLAY_TTL_HOURS <= 0`` ⇒ 整层摘除（回到「仅在连接时归档」的旧行为）。
    """
    if _WS_REPLAY_TTL_HOURS <= 0:
        return []
    own = conn is None
    conn = conn or get_connection()
    try:
        rows = conn.execute(
            "SELECT id, channel_id, created_at FROM flute_messages"
            " WHERE delivery_status = 'pending'").fetchall()
        ttl = _WS_REPLAY_TTL_HOURS * 3600.0
        expired = []
        for r in rows:
            age = _ws_age_seconds(r["created_at"])
            if age is not None and age > ttl:
                expired.append(r["id"])
        if expired:
            ph = ",".join("?" * len(expired))
            conn.execute(
                f"UPDATE flute_messages SET delivery_status = 'expired'"
                f" WHERE delivery_status = 'pending' AND id IN ({ph})", expired)
            conn.commit()
            _ws_log(f"[flute] retention sweep: {len(expired)} stale pending "
                    f"(>{_WS_REPLAY_TTL_HOURS}h) archived as expired")
        return expired
    finally:
        if own:
            conn.close()


def _ws_backlog_sweeper(stop: "threading.Event") -> None:
    """F6 后台巡检线程体：周期扫描待投堆积（出错绝不弄死线程）。

    同一线程先跑**时效归档**（`oldest` 有界；docs/delivery-reliability.md §7.2），再跑堆积告警。
    """
    while not stop.wait(max(0.1, _WS_BACKLOG_SWEEP_INTERVAL)):
        try:
            _ws_prune_orphan_pending()
        except Exception as exc:  # pragma: no cover - 巡检异常只留痕
            _ws_log(f"[flute][WARN] pending sweep failed: {exc!r}")
        try:
            _ws_expire_stale_pending()
        except Exception as exc:  # pragma: no cover - 巡检异常只留痕
            _ws_log(f"[flute][WARN] retention sweep failed: {exc!r}")
        try:
            _ws_backlog_alert_once()
        except Exception as exc:  # pragma: no cover - 巡检异常只留痕
            _ws_log(f"[flute][WARN] backlog sweep failed: {exc!r}")


def _ws_prune_agent_queue(agent_id: str) -> int:
    """重连后清理常驻队列：**已被处理过**的条目出队，避免与补投重复投递。

    判据：条目在 DB 里已不是 pending（补投置 replayed / 已送达置 delivered）
    ⇒ 它已经被别的路径送达或补投过，队列里的这份是残留，只去重不丢新。
    仍在 pending 的条目**保留**（非 DM 通道消息不在补投覆盖面内，靠常驻队列送达）。
    """
    if not _WS_QUEUE_RESIDENT:
        return 0
    q = _ws_queues_by_agent.get(agent_id)
    if q is None or q.empty():
        return 0
    items = []
    while True:
        try:
            items.append(q.get_nowait())
        except queue.Empty:
            break
    kept, dropped = [], 0
    try:
        conn = get_connection()
        for item in items:
            mid = _ws_msg_id(item)
            status = None
            if mid is not None:
                row = conn.execute(
                    "SELECT delivery_status FROM flute_messages WHERE id = ?", (mid,)
                ).fetchone()
                status = row["delivery_status"] if row else None
            if status is not None and status != "pending":
                dropped += 1
                continue
            kept.append(item)
        conn.close()
    except Exception as exc:  # pragma: no cover - 查询失败时保守保留
        _ws_log(f"[flute][WARN] queue prune skipped for {agent_id}: {exc!r}")
        kept = items
        dropped = 0
    for item in kept:
        try:
            q.put_nowait(item)
        except queue.Full:  # pragma: no cover - 回填不该失败
            break
    if dropped:
        _ws_log(f"[flute] WS queue prune: {agent_id} dropped {dropped} already-handled "
                f"item(s), kept {len(kept)} pending")
    return dropped


# ═══════════════════════════════════════════════════════
#  v3.0 WebSocket endpoint
# ═══════════════════════════════════════════════════════

_ws_lock = threading.RLock()

_ws_refcount: dict[str, int] = {}  # 每个传输键（agent_id / uid）的活动连接数


# ── P2 多设备：连接握手里的 device_id ─────────────────────────────────
def _ws_parse_device(raw: str) -> str:
    """校验/规范化客户端给的 `device_id`。空串 ⇒ 交给调用方走 legacy 通道。"""
    device_id = (raw or "").strip()
    if not device_id:
        return ""
    if not _WS_DEVICE_ID_RE.match(device_id):
        raise ValueError("device_id 形状不合法（1-64 位字母/数字/_.:@-）")
    return device_id


def _ws_principal(websocket, qs):
    """握手鉴权：返回 `(principal, uid, device_id, error)`。

    * `principal is None` ⇒ 凭据无效（调用方关连接 4002）
    * `error` 非空        ⇒ device_id 形状不合法（调用方关连接 4003）

    token 认三类凭据（与 HTTP 面同一套，不新开认证路径）：
      * `agent_keys` 里的 agent_key（agent）
      * `flute_agents.flute_token` / 动态 join token（存量 agent）
      * `credentials.cred_type='device_key'`（人；P2 起人也能挂 WS 多设备）
    """
    token = qs.get("token", [""])[0]
    if not token:
        return None, "", "", "missing token"
    agent = verify_agent_token(token)
    if agent:
        uid = agent.get("uid") or _ws_uid_for(agent["agent_id"])
        agent_id = agent["agent_id"]
        principal = {
            "agent_id": agent_id, "uid": uid, "kind": "agent",
            "display_name": agent.get("display_name") or agent_id,
            "handle": agent.get("handle") or "", "framework": agent.get("framework") or "",
            "credential": agent.get("credential") or "", "token": token,
        }
    else:
        account = unified_messages.account_for_credential(token)
        if not account:
            return None, "", "", "invalid token"
        uid = account["uid"]
        agent_id = accounts.agent_id_for_uid(uid) or uid
        principal = {
            "agent_id": agent_id, "uid": uid, "kind": account["kind"],
            "display_name": account["display_name"], "handle": account["handle"],
            "framework": account["framework"] or "", "credential": "device_key",
            "token": token,
        }
    try:
        device_id = _ws_parse_device(qs.get("device_id", [""])[0])
    except ValueError as exc:
        _ws_log(f"[flute][WARN] WS handshake rejected: {exc} "
                f"(agent={principal['agent_id']})")
        return principal, uid, "", str(exc)
    return principal, uid, device_id, ""


async def _ws_handler(websocket, path=None):
    """WebSocket connection handler —— 账号级、凭据鉴权、**多设备**（P2）。

    协议（设计 §6）：

        WS /ws?token=&device_id=
        服务端 → {"event":"connected", data:{...}}          （老客户端逐字兼容）
        客户端 → {"type":"sync","cursors":{"cv_x":12}}       （可选；现代客户端）
        服务端 → 该会话 seq>12 的消息帧 … → {"event":"sync_complete", data:{...}}
        服务端 → 实时消息帧（裸消息：与旧链路同形状）

    次序纪律（本卡验收「先入队、再补发、再转实时」）：投递队列**连接一建就挂上**，
    新消息在补发进行中照常入队；投递泵在补发（或 `FLUTE_WS_SYNC_WAIT` 宽限）结束前
    不启动 ⇒ 补发帧一定先于实时帧，且补发期间到达的消息一条不丢。

    Compatible with websockets >= 9.0 (path parameter optional for 13+).
    """
    # Parse token from path query string (works with both old and new websockets API)
    if hasattr(websocket, "request") and websocket.request is not None:
        req_path = websocket.request.path
    else:
        req_path = getattr(websocket, "path", path or "/")
    qs = parse_qs(req_path.split("?")[1]) if "?" in req_path else {}

    if not qs.get("token", [""])[0]:
        await websocket.close(4001, "Missing token")
        return

    principal, uid, device_raw, device_error = _ws_principal(websocket, qs)
    if principal is None:
        await websocket.close(4002, "Invalid token")
        return
    if device_error:                                   # device_id 不合形状
        await websocket.close(4003, device_error[:120])
        return

    agent_id = principal["agent_id"] or uid
    display_name = principal["display_name"]
    framework = principal.get("framework") or ""
    is_agent = principal.get("kind") == "agent" and bool(principal.get("agent_id"))

    # 老客户端（Hermes / Shepherd 现状）不带 device_id ⇒ 固定 legacy 设备 id：
    # 「一个账号只保留一条连接」的老行为因此逐字不变。
    legacy = not device_raw
    device_id = device_raw or _ws_default_device_id(agent_id)
    if legacy:
        _ws_log(f"[flute][WARN] WS handshake without device_id: {agent_id} ⇒ "
                f"assigned {device_id} (legacy single-device behaviour)")

    if is_agent:
        # Auto-register / dynamic join (same as SSE)
        conn = get_connection()
        existing = conn.execute(
            "SELECT 1 FROM flute_agents WHERE agent_id = ?", (agent_id,)
        ).fetchone()
        if not existing:
            conn.execute(
                "INSERT OR IGNORE INTO flute_agents (agent_id, display_name, framework, flute_token) VALUES (?, ?, ?, ?)",
                (agent_id, display_name, framework, principal["token"])
            )
            _ws_out(f"[flute] WS dynamic join: {agent_id} ({display_name})")
        conn.execute("DELETE FROM flute_tokens WHERE token = ?", (principal["token"],))
        conn.commit()
        conn.close()

        # v5.0：目录行必须有账号（uid + 别名）。动态加入是「目录里凭空多一行」的唯一入口，
        # 不在这里补账号，按老 agent_id / 显示名寻址就会解析不到 —— 那是半迁移状态。
        try:
            accounts.ensure_account_for_legacy_agent(agent_id, display_name, framework)
        except Exception as exc:  # pragma: no cover - 身份层降级不得拖死连接
            _ws_log(f"[flute][WARN] identity backfill on WS join failed for {agent_id}: "
                    f"{type(exc).__name__}: {exc}")

    # Register connection + take the account's **常驻** device queue (F1 + P2).
    # 每台设备一条常驻队列：多设备 fanout，谁也不抢谁的消息；断开不销毁队列。
    msg_queue: queue.Queue = _ws_agent_queue(agent_id) if legacy else \
        _ws_device_queue(uid, device_id)
    previous = _ws_register_device(uid, device_id, websocket, agent_id=agent_id,
                                   legacy=legacy)
    if previous is not None and previous is not websocket:
        # 同 device_id 重连 ⇒ 顶掉旧连接（legacy：老行为就是「后到的覆盖先到的」；
        # 现代设备：同一台设备不该有两条连接，顶掉比让两条抢队列更可预测）。
        try:
            await previous.close(4004, "replaced by a newer connection")
        except Exception:                          # pragma: no cover - 旧连接可能已死
            pass

    # v4.8 F2 收口：**重连成功** ⇒ 结束上一次的失联期（下次真的再失联才重新打第一行）
    _ws_alert_rearm(agent_id)

    if is_agent:
        conn = get_connection()
        conn.execute(
            "INSERT OR REPLACE INTO flute_connections (agent_id, connected_at) VALUES (?, datetime('now','localtime'))",
            (agent_id,)
        )
        conn.commit()
        conn.close()

    _ws_log(f"[flute] WS connected: {agent_id} ({display_name}) "
            f"[device={device_id} uid={uid} "
            f"devices={len(_ws_live_devices(uid))} refcount={_ws_refcount.get(agent_id, 1)}]")

    # v4.4: 记录「本次连接尚未协商」—— 老客户端不握手时服务端也不报错，
    # 但状态可查（/api/v1/agents 里 status=unnegotiated）。
    if is_agent:
        begin_adapter_connection(agent_id)

    # v4.4: 连接首帧下发 hello（协议版本 / 类型集 / 状态机 / 别名 / 契约指纹）。
    # 兼容性说明：hello 挂在既有 `connected` 帧的 data 里，而不是单独发一帧
    # 新 event —— 既有适配器（Hermes / Shepherd）对未知 event 帧会退化成
    # 「缺 type 的 chat」去解析，单独发帧会给线上网关制造假消息。
    # v4.6 加法：data 里多一个 connection_health 键（F4 双向健康检查能力声明）。
    # v5.1（P2）加法：`device_id` / `uid` / `devices` / `multi_device` —— 老客户端
    # 只读它认识的键，行为不变；它们**不进协议指纹**（指纹算的是 spec 真源）。
    await websocket.send(json.dumps({
        "event": "connected",
        "data": {
            "agent_id": agent_id,
            "display_name": display_name,
            "protocol_version": SPEC.version,
            "contract_fingerprint": SPEC.fingerprint,
            "hello": SPEC.hello_payload(),
            "connection_health": CONNECTION_HEALTH_CAPABILITY,
            # 把本 agent 的**未确认游标**随握手一起交给客户端
            # （加法、不进协议指纹；docs/delivery-reliability.md §7.4；
            #   老客户端只读它认识的键 ⇒ 行为不变）。
            "inbound_cursor": _ws_inbound_cursor(agent_id),
            # ── P2 多设备（加法）─────────────────────────────
            "uid": uid,
            "device_id": device_id,
            "legacy_device": legacy,
            "devices": sorted(_ws_live_devices(uid).keys()),
            "multi_device": {
                "device_id": device_id,
                "sync_type": WS_SYNC_TYPE,
                "sync_event": WS_SYNC_COMPLETE_EVENT,
                "receipt_type": WS_RECEIPT_TYPE,
                "sync_wait_s": _WS_SYNC_WAIT,
            },
        },
    }, ensure_ascii=False))

    # ── 补发（重连补齐）────────────────────────────────────────────
    if legacy:
        # 老链路逐字不变：按 DB 里 owed-to-me 的 pending 补投一次，再剪常驻队列残留。
        await _ws_replay_pending(agent_id, websocket, uid=uid, device_id=device_id)
        _ws_prune_agent_queue(agent_id)
    else:
        # 现代设备：等 sync（≤ _WS_SYNC_WAIT）→ 按游标补发 → 再补持久队列 → 放行泵。
        pass

    # ── 补发/实时 的次序闸（「先入队、再补发、再转实时」）───────────────
    sync_gate = asyncio.Event()
    sync_lock = asyncio.Lock()
    sync_state: dict = {"received": False, "done": False, "result": {}}
    if legacy:
        sync_gate.set()                              # 老客户端不等 sync：立刻转实时

    async def _bootstrap(cursors=None):
        """补发（可选游标）＋ 持久队列 ＋ 放行泵。幂等：整条连接只做一遍。"""
        async with sync_lock:
            if cursors is not None and not sync_state["received"]:
                sync_state["received"] = True
                sync_state["result"] = await _ws_sync_replay(
                    uid, device_id, websocket, cursors)
            if not sync_state["done"]:
                pending_n = await _ws_replay_pending_deliveries(
                    uid, device_id, websocket, agent_id=agent_id)
                sync_state["done"] = True
                if pending_n:
                    result = dict(sync_state["result"] or {})
                    result["pending_replayed"] = pending_n
                    sync_state["result"] = result
                sync_gate.set()
            return sync_state["result"]

    async def _wait_bootstrap():
        """泵启动前的一次等待：现代设备最多等 `_WS_SYNC_WAIT` 秒。"""
        if legacy:
            return
        try:
            await asyncio.wait_for(sync_gate.wait(), timeout=_WS_SYNC_WAIT)
        except asyncio.TimeoutError:
            # 没发 sync（或发得比宽限还晚）⇒ 只补持久队列，照常转实时。
            await _bootstrap()

    # Start a background task to pump messages from the queue
    async def pump_messages():
        import sys
        loop = asyncio.get_running_loop()
        pump_count = 0
        idle_ticks = 0

        def _already_sent(msg_json: str) -> bool:
            """设备级去重：这条消息**已经推给这台设备**了吗？

            判据换成了 `device_cursors`（设备自己的账），而不再是 DB 的
            `delivery_status`（账号级的账）。多设备下后者会把「另一台设备已收到」
            误判成「这台也收到」—— 那正是第二台永远收不到消息的原因。
            """
            try:
                data = json.loads(msg_json)
            except (json.JSONDecodeError, TypeError):
                return False
            # 兼容旧帧：#11 之后帧的会话号是 `conversation_id`，但**升级前就排在
            # 队列里的旧帧**可能只带旧名字 `unified_conv_id`（同值别名）——
            # 只读新名字会让这些帧的去重失效、游标不推进（投递记账会停）。
            conv_id = data.get("conversation_id") or data.get("unified_conv_id") or ""
            seq = data.get("seq")
            if not conv_id or seq is None:
                return False
            try:
                conn = get_connection()
                try:
                    cursor = unified_delivery.device_cursor(conn, device_id, conv_id, uid=uid)
                finally:
                    conn.close()
                return int(seq) <= int(cursor)
            except Exception:                      # pragma: no cover - 查询失败按「没发过」
                return False

        def _mark_delivered(msg_json: str) -> None:
            """成功后记账：DB 状态 + 设备游标 + 账号级回执 + 队列出队（一次连接一次提交）。"""
            try:
                data = json.loads(msg_json)
            except (json.JSONDecodeError, TypeError):
                return
            msg_row_id = data.get("id")
            key = unified_delivery.queue_key(msg_row_id, data.get("msg_id"))
            # 同上：旧帧只带 `unified_conv_id` ⇒ 不认它就不会推进设备游标。
            conv_id = data.get("conversation_id") or data.get("unified_conv_id") or ""
            seq = data.get("seq")
            if msg_row_id is None and not conv_id:
                return                             # 事件帧（receipt 等）：不记账
            try:
                conn = get_connection()
                try:
                    receipts = []
                    prev = None
                    if msg_row_id:
                        prev = conn.execute(
                            "SELECT delivery_status FROM flute_messages WHERE id = ?",
                            (msg_row_id,)).fetchone()
                        conn.execute(
                            "UPDATE flute_messages SET delivery_status = 'delivered'"
                            " WHERE id = ?", (msg_row_id,))
                    if conv_id and seq is not None:
                        # 推送成功 = 这台设备的 ack（与接线前的「发送成功即 delivered」
                        # 同口径）；同时把账号级 delivered 与队列出队一起推进。
                        unified_delivery.note_device_delivery(
                            conn, uid=uid, device_id=device_id,
                            conversation_id=conv_id, seq=seq, state="delivered")
                    # 表情回执（设计 §7.4）：推送成功 = 这条已送达 ⇒ 人发的消息插 👀
                    # 只在**真的发生** pending→delivered 时插 —— 断线补发/重放一条
                    # 早已送达的旧消息，不该把已经回复撤掉的 👀 又贴回去。
                    if msg_row_id and prev is not None and (prev["delivery_status"] or "") != "delivered":
                        receipts = reactions.add_receipts(conn, [msg_row_id])
                    unified_delivery.drop(conn, uid, key)
                    conn.commit()
                    _append_reaction_events(receipts)
                finally:
                    conn.close()
            except Exception:                      # pragma: no cover - best-effort
                pass

        def _bump_attempt(key: str) -> None:
            try:
                conn = get_connection()
                try:
                    unified_delivery.bump_attempt(conn, uid, key)
                    conn.commit()
                finally:
                    conn.close()
            except Exception:                      # pragma: no cover
                pass

        await _wait_bootstrap()                    # 「先补发、再转实时」

        while True:
            try:
                # v4.6 F1：**可取消的短轮询**代替 run_in_executor 阻塞等队列。
                # 接线前 `await loop.run_in_executor(None, msg_queue.get, True, 30)`：
                # 连接断开、任务被 cancel 后，那个线程池线程**仍卡在 get 上**，会把
                # 之后进来的**下一条**消息偷走丢进已取消的 future —— 常驻队列刚修好
                # 「断连不丢」，转头就被这条路径偷掉（实测：断连后投递，qsize=0
                # 而 DB 仍 pending）。轮询 ≤100ms，投递及时性不变。
                msg = msg_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(_WS_PUMP_POLL)
                idle_ticks += 1
                if idle_ticks % max(1, int(30 / _WS_PUMP_POLL)) != 0:
                    continue
                # ~每 30s 一次空闲巡检（与接线前同样的 30s 周期）
                # v4.9 日志规范：本条是**流水驱动** ⇒ debug 级（默认关）。
                if pump_count > 0:
                    _flute_debug(f"[flute][debug] pump_messages: idle 30s for {agent_id} "
                                 f"(sent {pump_count} msgs)")
                # v4.6 F1/F3：空闲时检查连接是否还开着 —— 判定已死就退出泵，
                # 让 _ws_connections 里的死连接被回收（投递时才能正确判「连接不在」）。
                _state = getattr(websocket, "state", None)
                if _state is not None and getattr(_state, "name", "") != "OPEN":
                    # v4.9 日志规范：**事件驱动**（连接状态变化）⇒ 保留并升为 WARN。
                    _ws_log(f"[flute][WARN] pump_messages: connection not open for {agent_id} "
                            f"(state={_state}) — reaping")
                    break
                # v4.6 F3 开关：接线前这里再手动 ping 一份（库 keepalive 已覆盖，
                # 冗余无害；FLUTE_WS_IDLE_PING=0 可摘除这份重复心跳）。
                if _WS_IDLE_PING:
                    try:
                        await websocket.ping()
                    except websockets.ConnectionClosed:
                        break
                continue
            idle_ticks = 0
            # v4.11/P2：投递前**按设备游标复核** —— 已推给这台设备的不再推第二遍
            # （补投/游标补发已推进游标，队列里那一份是残留）。
            if _already_sent(msg):
                _flute_debug(f"[flute][debug] pump_messages: skip already-sent "
                             f"msg_id={_ws_msg_id(msg)} device={device_id}")
                continue
            try:
                await websocket.send(msg)
            except Exception as send_exc:
                # v4.6 F2：推送失败**不得静默丢弃** —— 消息放回常驻队列 + ERROR 告警。
                # DB 里它仍是 pending（_mark_delivered 只在发送成功后调用），
                # 重连后由补投（DM）／持久队列送达，且不会重复（游标去重）。
                if isinstance(send_exc, websockets.ConnectionClosed):
                    # v4.9 日志规范：**事件驱动**（连接关闭）⇒ 保留并升为 WARN。
                    _ws_log(f"[flute][WARN] pump_messages: connection closed for {agent_id} "
                            f"after {pump_count} msgs")
                try:
                    msg_queue.put_nowait(msg)
                except queue.Full:
                    pass
                # P2：失败只记账（attempts += 1），**不删队列行** —— 等下次连接
                _bump_attempt(unified_delivery.queue_key(_ws_msg_id(msg), None))
                _ws_alert("push_failed", agent_id, msg_id=_ws_msg_id(msg),
                          detail=f"WS send failed after {pump_count} msgs "
                                 f"(device={device_id}): "
                                 f"{type(send_exc).__name__}: {send_exc}")
                break
            # Mark as delivered to prevent replay on reconnect
            await loop.run_in_executor(None, _mark_delivered, msg)
            # v4.8 F2 收口：**投递成功** ⇒ 重新武装（下次失联重新打第一行）
            _ws_alert_rearm(agent_id)
            pump_count += 1
            # v4.9 日志规范：**流水驱动**（前 3 条 + 每 50 条一次的过程播报）
            #   ⇒ debug 级（默认关）。「消息已投」的权威证据在 DB（delivered）。
            if pump_count <= 3 or pump_count % 50 == 0:
                _flute_debug(f"[flute][debug] pump_messages: sent #{pump_count} to {agent_id} "
                             f"(device={device_id} qsize={msg_queue.qsize()})")
    pump_task = asyncio.create_task(pump_messages())

    # v4.4: 入站帧读取任务 —— hello_ack（握手）/ ping（健康检查）之外，
    # P2 新增两类**加法**帧：`sync`（补发游标）与 `receipt`（设备级回执）。
    # 老客户端从不发这两类帧 ⇒ 行为与接线前一致（其余帧一律忽略）。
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
                # v4.6 F4：双向健康检查 —— 客户端定期发 `{"event":"ping"}`，
                # 服务端回 `{"event":"pong"}`。老客户端从不发这种帧 ⇒ 行为与接线前一致。
                if isinstance(data, dict) and data.get("event") == WS_PING_EVENT:
                    with _ws_lock:
                        _ws_last_seen[agent_id] = time.time()
                    try:
                        await websocket.send(json.dumps({
                            "event": WS_PONG_EVENT,
                            "data": {"agent_id": agent_id, "ts": time.time()},
                        }, ensure_ascii=False))
                    except websockets.ConnectionClosed:
                        break
                    continue
                if isinstance(data, dict) and str(
                        data.get("type") or data.get("event") or "") == WS_SYNC_TYPE:
                    try:
                        cursors = _ws_parse_sync_cursors(data.get("cursors"))
                    except ValueError as exc:
                        await websocket.send(json.dumps({
                            "event": "sync_error",
                            "data": {"error": str(exc)},
                        }, ensure_ascii=False))
                        continue
                    result = await _bootstrap(cursors)
                    try:
                        await websocket.send(json.dumps({
                            "event": WS_SYNC_COMPLETE_EVENT,
                            "data": {"device_id": device_id,
                                     "requested": cursors, **result},
                        }, ensure_ascii=False))
                    except websockets.ConnectionClosed:
                        break
                    continue
                if isinstance(data, dict) and str(
                        data.get("type") or data.get("event") or "") == WS_RECEIPT_TYPE:
                    try:
                        receipt = _ws_apply_receipt(uid, device_id, data)
                    except unified_messages.MessageApiError as exc:
                        await websocket.send(json.dumps({
                            "event": WS_RECEIPT_ACK_EVENT,
                            "data": {"error": exc.message, "code": exc.code},
                        }, ensure_ascii=False))
                        continue
                    try:
                        await websocket.send(json.dumps({
                            "event": WS_RECEIPT_ACK_EVENT, "data": receipt,
                        }, ensure_ascii=False))
                    except websockets.ConnectionClosed:
                        break
                    continue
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
                _ws_out(f"[flute] handshake error for {agent_id}: {exc!r}")

    read_task = asyncio.create_task(read_frames())

    # Queue registration is implicit in the `_ws_device_queue()` call above
    # (v4.6 F1: the queue is resident, not per-connection) — nothing to store here.

    # v4.6 F1 收口：连接的**摘除时机**必须准。
    # 投递前要查「连接在不在」（`_ws_connection_alive`），若这里拖到泵的 30s
    # 空闲超时之后才进 finally 摘连接，那 30s 内的投递就会把消息塞给一条**已死**
    # 的连接（消息不会丢，但白跑一趟 + 多一条 push_failed 告警）。所以改成
    # 「泵退出 **或** 读侧结束」二者先到即清理：泵自身的退出条件**逐字未变**
    # （发送失败 / 连接关闭 / 判死），只是不再阻塞清理。
    try:
        done, _pending = await asyncio.wait(
            {pump_task, read_task}, return_when=asyncio.FIRST_COMPLETED)
        for _t in (pump_task, read_task):
            if _t.done() and not _t.cancelled():
                _t.exception()  # 取走异常，免得 "never retrieved" 噪声
        if read_task in done and not pump_task.done():
            _ws_log(f"[flute] WS read side ended for {agent_id} — tearing down "
                    f"connection (queue kept resident)")
    except websockets.ConnectionClosed:
        pass
    finally:
        pump_task.cancel()
        read_task.cancel()
        # v4.6 F1：**队列不随连接销毁** —— 这里只摘连接，队列留在账号上，
        # 重连后由同一批队列继续投递（接线前这里连队列一起 pop，重连前投递即丢）。
        removed, remaining, _ = _ws_unregister_device(uid, device_id, websocket)
        # Only delete from DB when no more connections remain for this agent
        if remaining == 0 and agent_id:
            conn = get_connection()
            conn.execute("DELETE FROM flute_connections WHERE agent_id = ?", (agent_id,))
            conn.commit()
            conn.close()
        _ws_log(f"[flute] WS disconnected: {agent_id} device={device_id}"
                f"{' (all gone)' if remaining == 0 else f' ({remaining} remaining)'}"
                f" [queue kept resident]")

# NOTE(v4.6): agent 级队列注册表已上移到「连接层可靠性」段（_ws_queues_by_agent
# 现在是常驻表，不随连接销毁）——此处不再重复声明。


async def _ws_replay_pending(agent_id: str, websocket, uid: str = "",
                             device_id: str = ""):
    """Replay pending messages for an agent over WebSocket（老链路；行为逐字不变）。

    P2 加法：多两个可选参数 `uid` / `device_id` —— 补投成功后顺手推进**这台设备**
    的游标与账号级 delivered，并把该条从持久队列里出队。老调用方（不传）行为与
    接线前完全一致；游标只用于「这台设备已经收到的不再推第二遍」。
    """
    device_id = device_id or _ws_default_device_id(agent_id)
    uid = uid or _ws_uid_for(agent_id)
    try:
        conn = get_connection()
        candidates = conn.execute("""
            SELECT m.*, a.display_name as sender_name
            FROM flute_messages m
            LEFT JOIN flute_agents a ON a.agent_id = m.sender
            WHERE m.delivery_status = 'pending'
            ORDER BY m.id ASC
        """).fetchall()
        # 补投口径与**归属口径**同源（`_ws_pending_owed_to`；docs/delivery-reliability.md §7.1）——
        # 只补投「真欠本 agent」的条目。旧谓词的 `channel_id LIKE '%aid%'`
        # 会把 `svc:a` 误命中 `svc:a2`（子串陷阱）；
        # 改用 DM 两端精确解算。语义不变：仍只投给**对端**（`sender != aid`），
        # 仍按 id 升序、仍走下面「既有补投主体」逐字未改的发送/置 replayed 循环。
        rows = [r for r in candidates
                if agent_id in _ws_pending_owed_to(r["channel_id"], r["sender"])
                # #11：身份只看 `sender_uid` —— 自己的消息不回放给自己
                # （旧谓词比的是 `sender` 文本，改名的账号可能漏判）
                and str(r["sender_uid"] or "") != uid]

        if not rows:
            _ws_out(f"[flute] WS replay: 0 pending messages for {agent_id}")
            conn.close()
            return

        # v4.7 F5（加法）：补投前的**时效判断** —— 超过 N 小时的待投不再补投，改归档为
        # `expired`（既不投给接收方、也不再算待投）。时效内的行照常走下面的发送循环：
        # 既有补投主体（查询 / 发送 / 置 replayed）**逐字未改**。
        rows, expired_ids = _ws_split_replay_rows(rows)
        if expired_ids:
            placeholders = ",".join("?" * len(expired_ids))
            conn.execute(
                f"UPDATE flute_messages SET delivery_status = 'expired' "
                f"WHERE delivery_status = 'pending' AND id IN ({placeholders})",
                expired_ids,
            )
            conn.commit()
            _ws_log(f"[flute] WS replay: {len(expired_ids)} pending expired "
                    f"(>{_WS_REPLAY_TTL_HOURS}h) for {agent_id} — archived, not replayed")
        if not rows:
            conn.close()
            return

        # P2 加法：已经推给这台设备的（游标之前的）不再推第二遍。
        # 单设备（老适配器）时游标总是落后于待投 ⇒ 这条过滤恒不命中，行为不变。
        cursors: dict = {}
        filtered = []
        for row in rows:
            conv_id = row["unified_conv_id"] or ""
            seq = row["seq"]
            if conv_id and seq is not None:
                cur = cursors.get(conv_id)
                if cur is None:
                    cur = unified_delivery.device_cursor(conn, device_id, conv_id, uid=uid)
                    cursors[conv_id] = cur
                if int(seq) <= cur:
                    unified_delivery.drop(
                        conn, uid, unified_delivery.queue_key(row["id"], row["msg_id"]))
                    continue
            filtered.append(row)
        rows = filtered

        _ws_out(f"[flute] WS replay: found {len(rows)} pending for {agent_id}, sending...")
        replayed_ids = []
        for row in rows:
            # WS 帧：唯一形状来源 = `message_payload()`（#11）+ `replayed`
            replayed_ids.append(row["id"])
            await websocket.send(_ws_frame_json(conn, row, uid=uid, replayed=True))
            conv_id = row["unified_conv_id"] or ""
            if uid and conv_id and row["seq"] is not None:
                # 设备级游标 + 账号级 delivered + 出队（一次写全）
                unified_delivery.note_device_delivery(
                    conn, uid=uid, device_id=device_id, conversation_id=conv_id,
                    seq=row["seq"], state="delivered")
            unified_delivery.drop(
                conn, uid, unified_delivery.queue_key(row["id"], row["msg_id"]))

        if replayed_ids:
            placeholders = ",".join("?" * len(replayed_ids))
            conn.execute(
                f"UPDATE flute_messages SET delivery_status = 'replayed' WHERE id IN ({placeholders})",
                replayed_ids
            )
            conn.commit()
            _ws_out(f"[flute] WS replayed {len(replayed_ids)} pending messages for {agent_id}")

        conn.close()
    except Exception as e:
        _ws_out(f"[flute] WS replay error for {agent_id}: {e}")


# ═══════════════════════════════════════════════════════
#  P2：sync 协议 / 持久队列补发 / 设备级回执
# ═══════════════════════════════════════════════════════

def _ws_parse_sync_cursors(raw) -> dict:
    """客户端上报的游标 `{conversation_id: seq}`（形状不对 ⇒ ValueError）。

    游标是**客户端**的事：它说自己看到哪儿，服务端只按这个数补发。
    """
    if raw in (None, "", b""):
        return {}
    if not isinstance(raw, dict):
        raise ValueError("cursors 必须是对象：{conversation_id: seq}")
    if len(raw) > 200:
        raise ValueError("cursors 最多 200 条会话")
    out = {}
    for key, value in raw.items():
        conv_id = str(key or "").strip()
        if not conv_id or len(conv_id) > 64:
            raise ValueError(f"非法 conversation_id：{key!r}")
        try:
            seq = int(value)
        except (TypeError, ValueError):
            raise ValueError(f"非法游标 seq：{value!r}（会话 {conv_id}）")
        if seq < 0:
            raise ValueError(f"游标 seq 不能为负（会话 {conv_id}）")
        out[conv_id] = seq
    return out


async def _ws_sync_replay(uid: str, device_id: str, websocket, cursors: dict) -> dict:
    """按客户端游标补发：每个会话从 `cursor+1` 起补，补完转实时。

    设计 §6：「游标是客户端上报的，服务端只做比对与补发；服务端不猜客户端看到
    哪里。」起点**照客户端说的**（哪怕服务端自己的 `device_cursors` 更靠前 ——
    客户端可能本地丢了帧，它唯一能说清的就是「我看到哪儿」）。客户端按
    `(conversation_id, seq)` 去重，所以「宁多补一条」比「漏一条」安全。

    非参与者的会话**静默跳过**：WS 面不做 404 探针（HTTP 面才是权威判据）。
    """
    summary: dict = {"replayed": 0, "conversations": {}, "skipped": []}
    if not cursors:
        return summary
    conn = get_connection()
    try:
        for conv_id, from_seq in cursors.items():
            try:
                conv = unified_messages.require_participant(conn, conv_id, uid)
            except unified_messages.MessageApiError:
                summary["skipped"].append(conv_id)
                continue
            sent_to = int(from_seq)
            count = 0
            while True:
                # 只补**对端**的（#11）：把我自己发的回放给我自己既没有信息量，
                # 也会让客户端把自家消息当新入站再处理一遍。过滤在 SQL 里 ⇒
                # LIMIT / 游标推进语义不变（拿到的一页仍是「我方之外的下 N 条」）。
                page = unified_delivery.message_page(
                    conn, conv_id, sent_to, exclude_sender_uid=uid)
                if not page:
                    break
                for msg in page:
                    await websocket.send(_ws_frame_json(
                        conn, msg, uid=uid, replayed=True))
                    sent_to = int(msg["seq"])
                    count += 1
                    unified_delivery.note_device_delivery(
                        conn, uid=uid, device_id=device_id,
                        conversation_id=conv_id, seq=msg["seq"], state="delivered")
                conn.commit()
                if len(page) < unified_delivery.REPLAY_BATCH_LIMIT:
                    break
            summary["replayed"] += count
            summary["conversations"][conv_id] = {
                "from_seq": int(from_seq), "to_seq": sent_to, "count": count,
                "last_seq": int(conv["last_seq"] or 0),
            }
        return summary
    finally:
        conn.close()


async def _ws_replay_pending_deliveries(uid: str, device_id: str, websocket,
                                        *, agent_id: str = "") -> int:
    """重连补发**持久队列**（`pending_deliveries`）—— 进程重启后仍能投递的那条路径。

    与「按游标补发」互补：

      * 游标补发解决「这台设备看到哪儿」（任一台设备收到过、它没收到也算）
      * 持久队列解决「这条消息还没被**任何**设备确认收到」（含重启前入队的那批）

    两步都过同一道游标闸，所以不会重复；先写游标再出队，所以不会漏。
    """
    try:
        conn = get_connection()
    except Exception as exc:                       # pragma: no cover
        _ws_log(f"[flute][WARN] pending replay: db unavailable for {uid}: {exc!r}")
        return 0
    sent = 0
    try:
        items = unified_delivery.list_pending(conn, uid)
        if not items:
            return 0
        cursors: dict = {}
        for item in items:
            msg = dict(item["message"])
            key = item["key"]
            conv_id = msg.get("unified_conv_id") or ""
            seq = msg.get("seq")
            row_id = msg.get("id")
            cur = 0
            if conv_id:
                if conv_id not in cursors:
                    cursors[conv_id] = unified_delivery.device_cursor(
                        conn, device_id, conv_id, uid=uid)
                cur = cursors[conv_id]
            # 超补投时效已被巡检归档 ⇒ 出队，不再投
            if (msg.get("delivery_status") or "") == "expired":
                unified_delivery.drop(conn, uid, key)
                continue
            # #11：自己的消息不回放给自己（身份只看 `sender_uid`）
            if str(msg.get("sender_uid") or "") == uid:
                unified_delivery.drop(conn, uid, key)
                continue
            # 这台设备已经收到过 ⇒ 只出队
            if conv_id and seq is not None and int(seq) <= int(cur or 0):
                unified_delivery.drop(conn, uid, key)
                continue
            # WS 帧：唯一形状来源 = `message_payload()`（#11）+ `replayed`；
            # 记账仍用裸行（`msg`），wire 与账分开。
            try:
                await websocket.send(_ws_frame_json(conn, msg, uid=uid, replayed=True))
            except Exception:
                # 推送失败：**留在队列里**（attempts += 1），等下次连接
                unified_delivery.bump_attempt(conn, uid, key)
                conn.commit()
                raise
            if (msg.get("delivery_status") or "pending") == "pending" and row_id:
                conn.execute(
                    "UPDATE flute_messages SET delivery_status = 'replayed'"
                    " WHERE id = ? AND delivery_status = 'pending'", (row_id,))
            if conv_id and seq is not None:
                unified_delivery.note_device_delivery(
                    conn, uid=uid, device_id=device_id, conversation_id=conv_id,
                    seq=seq, state="delivered")
                cursors[conv_id] = int(seq)
            unified_delivery.drop(conn, uid, key)
            sent += 1
        conn.commit()
        if sent:
            _ws_out(f"[flute] WS pending queue replay: {sent} delivered to "
                    f"{agent_id or uid}/{device_id}")
        return sent
    finally:
        conn.close()


def _ws_push_event(uid: str, payload: dict, *, exclude_device: str = "") -> int:
    """把一帧**事件**（receipt / presence 之类，不是消息）推进账号的设备队列。"""
    try:
        raw = json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError):                # pragma: no cover
        return 0
    n = 0
    for device_id, q, _meta in _ws_known_devices(uid):
        if device_id == exclude_device:
            continue
        try:
            q.put_nowait(raw)
            n += 1
        except queue.Full:
            pass
    return n


def _ws_apply_receipt(uid: str, device_id: str, data: dict) -> dict:
    """WS 帧 `{"type":"receipt","conversation_id":"cv_x","seq":12,"state":"read"}`。

    `delivered` 设备级、`read` 账号级（设计 §4）；写口只有
    `unified_messages.record_receipt` 一处（HTTP 回执与 WS 回执同一段代码）。
    落库后把回执事件 fanout 给**对端**与**本账号其它设备**（设计 §5.1 的
    「推 A {receipt.read, seq}」+ 多设备已读同步）。
    """
    # 兼容旧客户端：ACK 帧的会话号可能只带旧名字 `unified_conv_id`
    # （与 `conversation_id` 同值别名）。只读新名字 ⇒ 旧 ACK 被静默丢弃，
    # 投递记账就停在原地。嵌套 `data` 里的旧写法一并认。
    _payload = data.get("data") or {}
    conv_id = str(data.get("conversation_id")
                  or data.get("unified_conv_id")
                  or _payload.get("conversation_id")
                  or _payload.get("unified_conv_id") or "").strip()
    if not conv_id:
        raise unified_messages.BadRequest("conversation_id 必填",
                                         code="conversation_required")
    seq = data.get("seq")
    if seq is None:
        seq = data.get("read_seq") if data.get("read_seq") is not None else data.get("delivered_seq")
    state = str(data.get("state") or "").strip()
    if not state:
        state = "read" if data.get("read") else "delivered"

    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = unified_messages.record_receipt(
                conn, uid=uid, conversation_id=conv_id, seq=seq, state=state,
                device_id=device_id)
            conv = unified_messages.require_participant(conn, conv_id, uid)
            conn.commit()
        except unified_messages.MessageApiError:
            conn.rollback()
            raise
        except sqlite3.OperationalError as exc:
            conn.rollback()
            raise unified_messages.MessageApiError(
                f"写冲突，请重试：{exc}", code="write_conflict", status=503)
        except BaseException:
            conn.rollback()
            raise
    finally:
        conn.close()

    peer = conv["participant_hi"] if conv["participant_lo"] == uid else conv["participant_lo"]
    event = {"event": "receipt",
             "data": {"conversation_id": conv_id, "uid": uid, "device_id": device_id,
                      "seq": int(seq or 0), "state": state,
                      "delivered_seq": result.get("delivered_seq"),
                      "read_seq": result.get("read_seq")}}
    if peer:
        _ws_push_event(_ws_uid_for(peer), event)
    # 本账号的**其它**设备：未读数跟着归零（read 是账号级事实）
    _ws_push_event(uid, dict(event, data=dict(event["data"], self=True)),
                   exclude_device=device_id)
    return result


def _ws_notify_agent(agent_id: str, msg_json: str):
    """把一条消息 fanout 到该账号的**所有设备**（P2；called from _delayed_worker）。

    与接线前的差别只有一处：队列从「每 agent 一条」变成「每 device 一条」，
    于是同一账号的两台设备**都能收到**（fanout），而不是谁先取走算谁的。

    投递前三查（**不静默丢弃**，与接线前同口径）：
      1) 一个已知设备都没有 ⇒ 建 legacy 设备队列保留待投（DB 仍 pending）＋ ERROR 告警
      2) 当前无活动连接      ⇒ 照样入队（常驻队列等重连）＋ ERROR 告警（失联期只打第一行）
      3) 队列满              ⇒ 保留待投（DB 仍 pending）＋ ERROR 告警

    v4.9 日志规范：①② 是**事件驱动** ⇒ `[flute][WARN]` 常驻可见；
    ③ 的「已入队」是**流水驱动** ⇒ `[flute][debug]`，默认不输出。
    """
    uid = _ws_uid_for(agent_id)
    entries = _ws_known_devices(uid)

    if not entries:
        if not _WS_QUEUE_RESIDENT:
            # 摘除开关：回到接线前行为（找不到队列 ⇒ 丢弃），但仍必须告警
            first = _ws_outage_first_line(agent_id)
            if first:
                _ws_log(f"[flute][WARN] _ws_notify_agent: NO QUEUE for {agent_id}")
            _ws_alert("no_connection", agent_id, msg_id=_ws_msg_id(msg_json),
                      detail="no resident queue (F1 disabled) — message dropped",
                      muted=not first)
            return
        # 首次投递即建 legacy 设备队列（老行为：队列挂在 agent 上、只建不删）
        _ws_agent_queue(agent_id)
        entries = _ws_known_devices(uid)

    if not _ws_connection_alive(agent_id):
        # 保留待投：消息在 DB 里仍是 pending，重连时由补投（DM）或常驻队列送达。
        # v4.8 F2 收口：失联期内**只打第一行** —— 否则一个 1.5h 的失联期会把
        # journal 刷成同一个 agent 的复读机（DB 仍逐条记账，对账不丢）。
        first = _ws_outage_first_line(agent_id)
        if first:
            _ws_log(f"[flute][WARN] _ws_notify_agent: NO QUEUE for {agent_id}")
        _ws_alert("no_connection", agent_id, msg_id=_ws_msg_id(msg_json),
                  detail="no live WS connection — message retained as pending "
                         "(delivered on reconnect)",
                  muted=not first)

    queued = 0
    for device_id, q, _meta in entries:
        try:
            q.put_nowait(msg_json)
            queued += 1
        except queue.Full:
            _ws_log(f"[flute][WARN] _ws_notify_agent: QUEUE FULL for "
                    f"{agent_id} (device={device_id})")
            _ws_alert("queue_full", agent_id, msg_id=_ws_msg_id(msg_json),
                      detail=f"resident queue full ({_WS_QUEUE_MAXSIZE}) "
                             f"device={device_id} — message retained "
                             f"as pending (delivered on reconnect)")
    _flute_debug(f"[flute][debug] _ws_notify_agent: queued to {agent_id} "
                 f"devices={queued}")


def _start_ws_server(host: str, port: int):
    """Start WebSocket server in a background thread."""
    # v4.6 F3：显式声明心跳间隔／超时阈值（不再吃库默认 20s/20s）。
    # 远端事件循环被一次长回调占住 >20s 就会被判死 —— 实测（见设计文档附录）
    # 服务端因此在连接建立 68s 后关闭了一条「客户端其实还活着」的连接。
    ping_interval = _WS_PING_INTERVAL if _WS_PING_INTERVAL > 0 else None
    ping_timeout = _WS_PING_TIMEOUT if _WS_PING_TIMEOUT > 0 else None

    async def _run():
        # websockets >= 13: serve(handler), < 13: serve(handler, host, port)
        # Use serve() as context manager (supported since 9.0)
        try:
            async with websockets.serve(_ws_handler, host, port,
                                        ping_interval=ping_interval,
                                        ping_timeout=ping_timeout):
                await asyncio.Future()  # run forever
        except TypeError:
            # Fallback for older websockets: serve(ws_handler, host, port, ...)
            server = await websockets.serve(_ws_handler, host, port,
                                            ping_interval=ping_interval,
                                            ping_timeout=ping_timeout)
            await asyncio.Future()  # run forever

    def _thread_target():
        asyncio.run(_run())

    t = threading.Thread(target=_thread_target, daemon=True, name="flute-ws")
    t.start()
    # v4.7 F6：待投堆积巡检 + 时效归档（见 docs/delivery-reliability.md §7.2；
    # 独立守护线程；纯 DB 扫描，不依赖 WS 连接）
    if (_WS_BACKLOG_MAX_AGE > 0 or _WS_BACKLOG_MAX_COUNT > 0
            or _WS_REPLAY_TTL_HOURS > 0):
        threading.Thread(target=_ws_backlog_sweeper, args=(_ws_backlog_stop,),
                         daemon=True, name="flute-backlog").start()
    _ws_log(f"[flute] WS server listening on {host}:{port} "
            f"(ping_interval={ping_interval}s, ping_timeout={ping_timeout}s, "
            f"queue_resident={_WS_QUEUE_RESIDENT}, alerts={_WS_PUSH_ALERT})")
    _age_knob = f">{int(_WS_BACKLOG_MAX_AGE)}s" if _WS_BACKLOG_MAX_AGE > 0 else "off"
    _cnt_knob = f">{_WS_BACKLOG_MAX_COUNT}条" if _WS_BACKLOG_MAX_COUNT > 0 else "off"
    _ws_log(f"[flute] 投递语义（P1 v4.7）：补投时效={_WS_REPLAY_TTL_HOURS}h（F5，<=0 即摘除）；"
            f"堆积判据：滞留{_age_knob} / 条数{_cnt_knob}"
            f"（F6，巡检 {_WS_BACKLOG_SWEEP_INTERVAL}s，冷却 {int(_WS_BACKLOG_ALERT_COOLDOWN)}s）")
    _rf = "on" if _WS_REPLAY_TTL_HOURS > 0 else "off"
    _ws_log(f"[flute] 待投归属口径 v4.10：归属≡补投（只欠收件方）；"
            f"时效归档巡检={_rf}（判据同 F5 TTL）")


def main():
    global ADMIN_TOKEN

    # v4.6 F3 可观测性：stdout 行缓冲。systemd 下 python 的 stdout 是块缓冲，
    # `[flute] WS connected: …` 这类连接生命周期 print 会**迟到或根本看不到**
    # 排查 2026-09-24 事故时 journal 里只看到 stderr 的行）。
    try:
        import sys as _sys
        _sys.stdout.reconfigure(line_buffering=True)
    except Exception:  # pragma: no cover - 老解释器/非 tty 环境
        pass

    parser = argparse.ArgumentParser(description="牧笛服务器 · Flute Post Server v2.1")
    parser.add_argument("--port", type=int, default=8765, help="Server port (default: 8765)")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--ws-port", type=int, default=None, help="WebSocket port (default: same as --port)")
    args = parser.parse_args()

    init_db()
    # 投递队列的 DDL + 孤儿清理：`ensure_delivery_schema` 内含 `prune_orphans`，
    # 启动即对账一次（消息行已不在的待投行不该继续欠着）。
    try:
        _delivery_conn = get_connection()
        try:
            unified_delivery.ensure_delivery_schema(_delivery_conn)
            _delivery_conn.commit()
        finally:
            _delivery_conn.close()
    except Exception as exc:  # pragma: no cover - 兜底：启动不因对账失败而失败
        _ws_log(f"[flute][WARN] delivery schema/prune at startup failed: {exc!r}")
    # 事件账本（P0-A）：独立文件 + 启动时一次 30 天巡检 + 每天一次（设计 §八）
    im_events.init_events_db()
    im_events.start_prune_thread()
    # 表情回执 TTL 兜底（设计 §7.4）：每 30 秒撤掉超过 10 分钟仍挂着的 👀
    _start_reaction_ttl_thread()
    # 授权到期巡检（设计 approval.md §11.2）：到期未决策 ⇒ expired（fail-closed）
    _start_approval_sweep_thread()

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
    _ws_out(f"🎵 牧笛启动 · Flute Post v3.0 running on http://{args.host}:{args.port}")
    _ws_out(f"   Web UI:  http://localhost:{args.port}")
    _ws_out(f"   API:     http://localhost:{args.port}/api/v1")
    _ws_out(f"   DB:      {DB_PATH}")
    _ws_out(f"   Events:  {im_events.events_db_path()}")
    _ws_out(f"   Admin:   {ADMIN_TOKEN[:16]}... (saved to .admin_token)")

    # ── WebSocket server (v3.0) ──────────────────────────
    ws_port = args.ws_port or (args.port + 1)  # default: HTTP port + 1, avoid conflict
    if HAS_WEBSOCKETS:
        _start_ws_server(args.host, ws_port)
        _ws_out(f"   WS:      ws://localhost:{ws_port}/ws")
    else:
        _ws_out(f"   WS:      disabled (pip install websockets)")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        _ws_out("\n🛑 牧笛关闭 · Flute Post stopped")
        server.shutdown()


if __name__ == "__main__":
    main()
