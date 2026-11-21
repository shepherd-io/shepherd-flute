#!/usr/bin/env python3
"""牧笛事件账本 · Flute IM event ledger（P0-A）

真源：牧笛客户端架构设计「事件模型」一节。

一句话：**事件账本是独立文件 `$FLUTE_DATA_DIR/events.db`，不进 `flute.db`。**

为什么独立（设计 §八 的四条理由，逐条落在代码里）：

1. `flute.db` 是写热点（消息 / 连接 / 游标），事件流是另一个量级（一轮对话几十条），
   混库会把两套写放同一把锁上 ⇒ 放大锁竞争。
2. 事件按 30 天滚动删除；独立文件可以整库归档 / 重建，**不影响消息**。
3. 事件是「过程」，消息是「内容」，生命周期本来就不同。
4. 迁移与备份可以分开做：消息丢不得，过程可以重建。

代价（设计已定）：SQLite 不能跨库 join，所以 `message` 事件里放的是
`unified_messages.message_payload()` 的**渲染所需字段**（含 `msg_id` / `seq` /
`sender_*` / `content`），正文仍只存一份在 `flute_messages`。

四条纪律：

1. **事件不可变**：不改、不删单条；状态变化发**新事件**（如 `approval_resolved`）。
2. **`id` 单调递增**（AUTOINCREMENT，按库）：断线补齐只认 `after_id`，不用消息 `seq`。
3. **写入只在这一处**（`append_event`）—— 所有 kind 走同一张表、同一套校验。
4. **推送是「尽力而为」**：进程内 pub/sub 只负责「连着的客户端更快看到」，
   真实账本永远是 SQLite；订阅者队列满了就丢最新一条（客户端重连时用
   `after_id` 补齐），绝不因为推送失败而阻塞写入。
"""

from __future__ import annotations

import json
import os
import queue
import sqlite3
import sys
import threading
import time

import db


#: 账本文件名（与 `flute.db` 同目录，不同文件）
EVENTS_DB_NAME = "events.db"

#: `kind` 白名单 —— 与设计 §八 逐字一致。写入前校验：拼错的 kind 不许进账本
#: （否则前端收到未知事件只能静默丢弃，等于账本里藏了垃圾）。
EVENT_KINDS = (
    "message",
    "typing",
    "tool_start",
    "tool_end",
    "approval_request",
    "approval_resolved",
    "done",
    "error",
    # 表情回应（设计 §七 追加需求）：只写事件表，不写 flute_messages、不占 seq、
    # 不进状态机。payload = {msg_id, message_id, seq, emoji, action, source}
    "reaction",
    # 智能体工具进度（设计 §3.2）：只写事件表（只给人看），不写 flute_messages、
    # 不占 seq、不进状态机。payload = {tool, state, summary, ts, turn_id}
    "agent_progress",
)

#: `/events` 分页（事件比消息密，默认一页给 200）
DEFAULT_LIMIT = 200
MAX_LIMIT = 500

#: 保留天数（设计 §八「保留 30 天」）
RETENTION_DAYS = int(os.environ.get("FLUTE_EVENTS_RETENTION_DAYS", "30"))

#: 过程面里更短寿的一类：工具进度只对「当下这一轮」有意义，7 天足够
#: （设计 §3.3）。按 kind 单列，避免为了进度把消息保留期一起缩短。
PROGRESS_KIND = "agent_progress"
PROGRESS_RETENTION_DAYS = int(os.environ.get("FLUTE_PROGRESS_RETENTION_DAYS", "7"))

#: 巡检周期（秒）：每天一次
PRUNE_INTERVAL_SECONDS = float(os.environ.get("FLUTE_EVENTS_PRUNE_INTERVAL", "86400"))

#: 单个订阅者的队列深度上限。聊天一轮几十条；1000 条 ≈ 天量，
#: 真排到这里说明客户端不读也不断线 —— 丢掉最新的一条并留痕，不阻塞写入。
SUBSCRIBER_QUEUE_SIZE = 1000


SCHEMA = """
CREATE TABLE IF NOT EXISTS im_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    conversation_id TEXT NOT NULL,
    kind            TEXT NOT NULL,
    payload         TEXT NOT NULL,
    created_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_im_events_conv ON im_events(conversation_id, id);
"""


# ══════════════════════════════════════════════════════════════════
#  日志：一行 = 一笔 write（与 db.py 的 `_out()` 同一纪律）
# ══════════════════════════════════════════════════════════════════

def _out(line: str) -> None:
    sys.stdout.write(line.rstrip("\n") + "\n")
    sys.stdout.flush()


def _log(line: str) -> None:
    _out(f"[flute] {line}")


# ══════════════════════════════════════════════════════════════════
#  错误
# ══════════════════════════════════════════════════════════════════

class BadEventCursor(ValueError):
    """`after_id` / `limit` 形状不合法（服务端翻译成 400）。"""


# ══════════════════════════════════════════════════════════════════
#  路径 / 连接
# ══════════════════════════════════════════════════════════════════

def events_db_path() -> str:
    """账本路径：`FLUTE_DATA_DIR` > `db.DB_DIR`（**运行时**解析）。

    与 `db.DB_PATH` 同一处根目录（同一实例的消息与过程必须落在同一个 data 目录，
    备份 / 归档才好一起做）。运行时读取而不是模块级常量：测试用临时
    `FLUTE_DATA_DIR` 启隔离子进程，同进程内的单测也要指向那一个目录。
    """
    data_dir = os.environ.get("FLUTE_DATA_DIR") or db.DB_DIR
    return os.path.join(data_dir, EVENTS_DB_NAME)


def _connect() -> sqlite3.Connection:
    """唯一连接口：WAL ＋ 显式 busy_timeout（与 `db._connect()` 同口径）。"""
    path = events_db_path()
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    created = not os.path.exists(path)
    conn = sqlite3.connect(path, timeout=max(0.0, db.DB_BUSY_TIMEOUT_MS / 1000.0))
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {db.DB_BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA journal_mode=WAL")
    if created:
        # 过程面比内容面更私密（工具参数可能带路径 / 口令），文件默认 0600。
        _chmod_private(path)
    return conn


def _chmod_private(path: str) -> None:
    for candidate in (path, path + "-wal", path + "-shm"):
        try:
            if os.path.exists(candidate):
                os.chmod(candidate, 0o600)
        except OSError:  # pragma: no cover - 非 POSIX / 权限不足时不影响可用性
            pass


def init_events_db() -> None:
    """建表 + 建索引 + 0600（幂等）。启动时调一次。"""
    conn = _connect()
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()
    _chmod_private(events_db_path())


# ══════════════════════════════════════════════════════════════════
#  进程内 pub/sub（SSE 用；断线补齐仍靠 after_id 重放）
# ══════════════════════════════════════════════════════════════════

_subscribers_lock = threading.Lock()
_subscribers: dict[str, set[queue.Queue]] = {}
_dropped_frames = 0


def subscribe(conversation_id: str) -> queue.Queue:
    """订阅一条会话的新事件（拿到自己的队列）。

    🔴 调用方**必须**在 `finally` 里 `unsubscribe()`：SSE 断开要清理订阅，
    否则队列与连接对象常驻 = 泄漏。
    """
    sub: queue.Queue = queue.Queue(maxsize=SUBSCRIBER_QUEUE_SIZE)
    with _subscribers_lock:
        _subscribers.setdefault(conversation_id, set()).add(sub)
    return sub


def unsubscribe(conversation_id: str, sub: queue.Queue) -> None:
    with _subscribers_lock:
        bucket = _subscribers.get(conversation_id)
        if bucket is None:
            return
        bucket.discard(sub)
        if not bucket:
            _subscribers.pop(conversation_id, None)


def subscriber_count(conversation_id: str = "") -> int:
    """当前订阅者数（无参 = 全局）。断线泄漏排查用。"""
    with _subscribers_lock:
        if conversation_id:
            return len(_subscribers.get(conversation_id, ()))
        return sum(len(bucket) for bucket in _subscribers.values())


def _publish(event: dict) -> None:
    """把事件分发给订阅者（非阻塞；满则丢，客户端靠 after_id 补齐）。"""
    global _dropped_frames
    with _subscribers_lock:
        targets = list(_subscribers.get(event["conversation_id"], ()))
    for sub in targets:
        try:
            sub.put_nowait(event)
        except queue.Full:
            _dropped_frames += 1
            _out(f"[flute][WARN] im_events: subscriber queue full "
                 f"conv={event['conversation_id']} id={event['id']} "
                 f"（客户端重连后用 after_id 补齐）")


# ══════════════════════════════════════════════════════════════════
#  写 / 读 / 保留
# ══════════════════════════════════════════════════════════════════

def parse_cursor(value) -> int:
    """`after_id` 解析（缺省 0）。非法 ⇒ `BadEventCursor`（服务端 400）。"""
    if value is None or value == "":
        return 0
    try:
        cursor = int(value)
    except (TypeError, ValueError):
        raise BadEventCursor(f"after_id 必须是非负整数，收到 {value!r}")
    if cursor < 0:
        raise BadEventCursor(f"after_id 必须是非负整数，收到 {value!r}")
    return cursor


def append_event(conversation_id: str, kind: str, payload: dict) -> int:
    """追加一条**不可变**事件，返回 `im_events.id`。

    - `kind` 必须在白名单内；`payload` 必须是 dict（会被序列化成 JSON 文本）
    - 落库成功后才推送（订阅者看不到没落库的事件）
    - 失败直接抛（调用方决定降级还是上抛：消息事件的调用方**只降级**——
      记过程失败不能把「消息已落库」的结果改口成失败）
    """
    conversation_id = (conversation_id or "").strip()
    if not conversation_id:
        raise ValueError("append_event 需要 conversation_id")
    if kind not in EVENT_KINDS:
        raise ValueError(f"未知事件类型 {kind!r}（白名单：{', '.join(EVENT_KINDS)}）")
    if not isinstance(payload, dict):
        raise ValueError("payload 必须是 dict（会按 JSON 存）")
    body = json.dumps(payload, ensure_ascii=False)
    created_at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())

    conn = _connect()
    try:
        cur = conn.execute(
            "INSERT INTO im_events (conversation_id, kind, payload, created_at)"
            " VALUES (?, ?, ?, ?)",
            (conversation_id, kind, body, created_at))
        conn.commit()
        event_id = int(cur.lastrowid or 0)
    finally:
        conn.close()

    _publish({
        "id": event_id,
        "conversation_id": conversation_id,
        "kind": kind,
        "payload": payload,
        "created_at": created_at,
    })
    return event_id


def _row_to_event(row) -> dict:
    try:
        payload = json.loads(row["payload"])
    except (json.JSONDecodeError, TypeError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    return {
        "id": int(row["id"]),
        "conversation_id": row["conversation_id"],
        "kind": row["kind"],
        "payload": payload,
        "created_at": row["created_at"],
    }


def list_events(conversation_id: str, after_id: "int | str" = 0,
                limit: "int | str" = DEFAULT_LIMIT) -> dict:
    """增量读：`id > after_id`，按 id 升序，`limit` 条。

    返回 `{conversation_id, after_id, events, has_more}`（对端形状在 server 侧组装）。
    """
    conversation_id = (conversation_id or "").strip()
    if not conversation_id:
        raise ValueError("list_events 需要 conversation_id")
    cursor = parse_cursor(after_id)
    try:
        limit = int(limit)
    except (TypeError, ValueError):
        raise BadEventCursor(f"limit 必须是正整数，收到 {limit!r}")
    limit = min(MAX_LIMIT, max(1, limit))

    conn = _connect()
    try:
        rows = conn.execute(
            "SELECT * FROM im_events WHERE conversation_id = ? AND id > ?"
            " ORDER BY id ASC LIMIT ?",
            (conversation_id, cursor, limit + 1)).fetchall()
    finally:
        conn.close()

    has_more = len(rows) > limit
    return {
        "conversation_id": conversation_id,
        "after_id": cursor,
        "events": [_row_to_event(row) for row in rows[:limit]],
        "has_more": has_more,
    }


def prune(days: int = RETENTION_DAYS,
          progress_days: int = PROGRESS_RETENTION_DAYS) -> int:
    """删掉过期事件，返回删除条数（不可变纪律允许的唯一删除面）。

    两条线：全部事件按 `days`（默认 30 天）；`agent_progress` 额外按更短的
    `progress_days`（默认 7 天）。第二条按 kind 精确匹配 —— 进度是过程面里
    最碎的噪声，留短一点，但不动消息面。
    """
    days = max(1, int(days))
    progress_days = max(1, int(progress_days))
    conn = _connect()
    try:
        cur = conn.execute(
            "DELETE FROM im_events WHERE created_at < datetime('now','localtime', ?)",
            (f"-{days} days",))
        deleted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        if progress_days < days:
            cur = conn.execute(
                "DELETE FROM im_events WHERE kind = ? AND created_at < datetime('now','localtime', ?)",
                (PROGRESS_KIND, f"-{progress_days} days"))
            deleted += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        conn.commit()
    finally:
        conn.close()
    return deleted


# ══════════════════════════════════════════════════════════════════
#  写入时机：消息落库并 commit **之后**，把 message_payload 存成一条事件
# ══════════════════════════════════════════════════════════════════

def record_message_event(message_id, conn: sqlite3.Connection | None = None) -> int:
    """消息已 commit 后调用：把 `message_payload()` 原样记成 `kind=message`。

    为什么 payload 用 `message_payload()`：前端要能**直接渲染**（与
    `/conversations/{id}/messages` 同一形状），不在前端再造一套字段映射。
    跨库不能 join ⇒ 事件里自带渲染所需字段（设计 §八 的已知代价）。
    """
    import unified_messages          # 延迟导入：unified_messages 也依赖 db，模块级互导易成环

    own = conn is None
    conn = conn or db.get_connection()
    try:
        row = conn.execute("SELECT * FROM flute_messages WHERE id = ?",
                           (int(message_id),)).fetchone()
        if row is None:
            return 0
        payload = unified_messages.message_payload(conn, row)
    finally:
        if own:
            conn.close()
    conversation_id = payload.get("conversation_id") or ""
    if not conversation_id:
        # 频道广播 / 归集消息没有 1:1 会话 id ⇒ 事件面不适用（不伪造一个）
        return 0
    return append_event(conversation_id, "message", payload)


# ══════════════════════════════════════════════════════════════════
#  保留巡检：启动时一次 + 每天一次
# ══════════════════════════════════════════════════════════════════

_prune_thread: threading.Thread | None = None


def prune_once(days: int = RETENTION_DAYS) -> int:
    deleted = prune(days)
    _log(f"im_events prune: deleted={deleted} older_than_days={days} "
         f"db={events_db_path()}")
    return deleted


def start_prune_thread(days: int = RETENTION_DAYS,
                       interval: float = PRUNE_INTERVAL_SECONDS) -> threading.Thread:
    """守护线程：立刻 prune 一次，然后每 `interval` 秒一次。幂等（不会起两个）。"""
    global _prune_thread
    if _prune_thread is not None and _prune_thread.is_alive():
        return _prune_thread

    def _loop() -> None:
        while True:
            try:
                prune_once(days)
            except Exception as exc:  # noqa: BLE001 - 巡检失败不得拖垮服务
                _out(f"[flute][WARN] im_events prune failed: {type(exc).__name__}: {exc}")
            time.sleep(max(60.0, float(interval)))

    thread = threading.Thread(target=_loop, name="im-events-prune", daemon=True)
    thread.start()
    _prune_thread = thread
    return thread


__all__ = [
    "EVENT_KINDS", "DEFAULT_LIMIT", "MAX_LIMIT", "RETENTION_DAYS",
    "PROGRESS_KIND", "PROGRESS_RETENTION_DAYS",
    "BadEventCursor", "events_db_path", "init_events_db",
    "append_event", "list_events", "parse_cursor", "prune", "prune_once",
    "record_message_event", "start_prune_thread",
    "subscribe", "unsubscribe", "subscriber_count",
]
