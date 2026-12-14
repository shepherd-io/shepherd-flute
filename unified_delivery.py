#!/usr/bin/env python3
"""多设备投递 · 离线持久队列（P2）

真源：Obsidian「牧笛统一通信模型 v0.1」§4（投递状态机）/ §6（多设备与离线同步）/
§7（顺序、幂等与一致性）。本模块只做**存储面**；连接与投递在 server.py。

四张既有表 + 一张新表：

    conversations     last_seq（seq 分配器）
    flute_messages    unified_conv_id / seq（会话内单调序，补发的锚）
    device_cursors    (device_id, conversation_id) → last_seq / last_read_seq
    receipts          (conversation_id, uid) → delivered_seq / read_seq（账号级）
    pending_deliveries(uid, msg_id, enqueued_at, attempts)  ← 本模块新增

三条纪律：

1. **队列是账号级的持久队列**。消息**落库即入队**（与消息同一事务），
   **任一设备 ack 即出队**（账号级 delivered）—— 与设计 §4「delivered 取任一设备」
   同口径。进程重启不丢：状态全在 DB，内存里只有连接与投递泵。
2. **补发按会话 seq 补齐**（`last_seq = max(...)`，只升不降）。游标是**客户端上报**的，
   服务端只做比对与补发；服务端自己那份（`device_cursors.last_seq`）只用来
   「已经推给这台设备的别再推一遍」。
3. **失败留在表里**。推送失败只 `attempts += 1`（上限 `MAX_ATTEMPTS` 之后仍然留着，
   等下次连接），绝不删行 —— 删行 = 静默丢消息，正是本卡要消灭的东西。

只用标准库；`unified_model` / `unified_messages` 都在函数内延迟导入（避免导入环）。
"""

import sqlite3

#: 单次补发的上限（一个账号一次最多补这么多条；其余留到下一轮/下一次连接）
REPLAY_BATCH_LIMIT = 200

#: 推送失败重试记账上限（设计 §6：「发送失败重试三次后留在表里，等下次连接」）
MAX_ATTEMPTS = 3


# ══════════════════════════════════════════════════════════════════
#  建表（幂等，只做加法）
# ══════════════════════════════════════════════════════════════════

PENDING_SCHEMA = """
-- 离线持久队列：一行 = 一条「已落库、还没被任何设备确认收到」的消息。
--   uid        收件方账号（不是设备：任一设备收到即整行出队）
--   msg_id     幂等键（旧接口没有 msg_id 的消息用 `row:<id>` 合成，仍然唯一）
--   enqueued_at / attempts  设计 §6 的字段；attempts 只记账，不因超限删行
--   row_id / conversation_id / seq  补发用（按会话 seq 排序 + 游标过滤）
CREATE TABLE IF NOT EXISTS pending_deliveries (
    uid             TEXT NOT NULL,
    msg_id          TEXT NOT NULL,
    enqueued_at     TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    row_id          INTEGER,
    conversation_id TEXT DEFAULT '',
    seq             INTEGER,
    PRIMARY KEY (uid, msg_id)
);
CREATE INDEX IF NOT EXISTS idx_pending_deliveries_uid
    ON pending_deliveries(uid, enqueued_at);
CREATE INDEX IF NOT EXISTS idx_pending_deliveries_conv
    ON pending_deliveries(conversation_id, seq);
"""


def ensure_delivery_schema(conn: sqlite3.Connection) -> dict:
    """建 `pending_deliveries`（幂等）并清掉指向已删消息的孤儿行。由 `db.ensure_schema()` 调。"""
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    conn.executescript(PENDING_SCHEMA)
    orphans = prune_orphans(conn)
    conn.commit()
    return {"orphans_pruned": orphans}


def prune_orphans(conn: sqlite3.Connection) -> int:
    """删掉指向已不存在消息的队列行（消息被清理时留下的死账）。返回条数。"""
    try:
        cur = conn.execute(
            "DELETE FROM pending_deliveries WHERE row_id IS NULL"
            " OR row_id NOT IN (SELECT id FROM flute_messages)")
        return int(cur.rowcount or 0)
    except sqlite3.Error:                          # pragma: no cover - 老库无表
        return 0


# ══════════════════════════════════════════════════════════════════
#  入队 / 出队
# ══════════════════════════════════════════════════════════════════

def queue_key(row_id, msg_id) -> str:
    """队列主键：优先用客户端的 `msg_id`；旧接口没有 msg_id ⇒ `row:<id>`（仍然唯一）。

    两者都没有（事件帧，不是消息）⇒ 空串：`drop()` 会空删，不会误删别人的账。
    """
    msg = str(msg_id or "").strip()
    if msg:
        return msg
    if row_id is None:
        return ""
    return f"row:{int(row_id)}"


def enqueue(conn: sqlite3.Connection, *, uid: str, row_id: int,
            msg_id: str = "", conversation_id: str = "",
            seq: "int | None" = None) -> bool:
    """落库即入队（幂等：同一 (uid, msg_id) 只一行）。返回是否新插入。"""
    uid = (uid or "").strip()
    if not uid or row_id is None:
        return False
    key = queue_key(row_id, msg_id)
    cur = conn.execute(
        "INSERT OR IGNORE INTO pending_deliveries"
        " (uid, msg_id, row_id, conversation_id, seq, enqueued_at, attempts)"
        " VALUES (?, ?, ?, ?, ?, datetime('now','localtime'), 0)",
        (uid, key, int(row_id), conversation_id or "",
         int(seq) if seq is not None else None))
    return cur.rowcount > 0


def enqueue_message(conn: sqlite3.Connection, row, recipient_uid: str) -> bool:
    """按一条 `flute_messages` 行入队（取 id / msg_id / 会话 / seq）。"""
    if row is None or not recipient_uid:
        return False
    return enqueue(
        conn, uid=recipient_uid, row_id=int(row["id"]),
        msg_id=row["msg_id"] or "",
        conversation_id=row["unified_conv_id"] or "",
        seq=row["seq"] if row["seq"] is not None else None,
    )


def drop(conn: sqlite3.Connection, uid: str, key: str) -> int:
    """出队一行的精确版（补发成功后调用）。"""
    cur = conn.execute(
        "DELETE FROM pending_deliveries WHERE uid = ? AND msg_id = ?",
        (uid, key))
    return int(cur.rowcount or 0)


def drop_through(conn: sqlite3.Connection, uid: str, conversation_id: str,
                 seq) -> int:
    """账号级 delivered ⇒ 该会话里 seq 之前的队列行一并出队（只升不降的后果）。"""
    if not uid or not conversation_id or seq is None:
        return 0
    cur = conn.execute(
        "DELETE FROM pending_deliveries WHERE uid = ? AND conversation_id = ?"
        " AND seq IS NOT NULL AND seq <= ?",
        (uid, conversation_id, int(seq)))
    return int(cur.rowcount or 0)


def bump_attempt(conn: sqlite3.Connection, uid: str, key: str) -> int:
    """推送失败记一笔（**不删行**，等下次连接）。返回当前 attempts。"""
    conn.execute(
        "UPDATE pending_deliveries SET attempts = attempts + 1"
        " WHERE uid = ? AND msg_id = ?", (uid, key))
    row = conn.execute(
        "SELECT attempts FROM pending_deliveries WHERE uid = ? AND msg_id = ?",
        (uid, key)).fetchone()
    return int(row["attempts"]) if row else 0


def count_pending(conn: sqlite3.Connection, uid: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM pending_deliveries WHERE uid = ?", (uid,)).fetchone()
    return int(row["n"] or 0) if row else 0


def list_pending(conn: sqlite3.Connection, uid: str,
                 limit: int = REPLAY_BATCH_LIMIT) -> list:
    """该账号的待投队列（按入队顺序），每条带**完整消息行**（补发帧与旧链路同形状）。

    返回 `[{"key", "attempts", "enqueued_at", "message": {...}}]`。
    """
    limit = max(1, min(int(limit or REPLAY_BATCH_LIMIT), REPLAY_BATCH_LIMIT))
    rows = conn.execute(
        "SELECT p.msg_id AS pending_key, p.attempts AS pending_attempts,"
        " p.enqueued_at AS pending_enqueued_at, m.*"
        " FROM pending_deliveries p JOIN flute_messages m ON m.id = p.row_id"
        " WHERE p.uid = ?"
        " ORDER BY p.enqueued_at ASC, m.id ASC LIMIT ?",
        (uid, limit)).fetchall()
    out = []
    for row in rows:
        message = {k: row[k] for k in row.keys()
                   if not k.startswith("pending_")}
        out.append({
            "key": row["pending_key"],
            "attempts": int(row["pending_attempts"] or 0),
            "enqueued_at": row["pending_enqueued_at"] or "",
            "message": message,
        })
    return out


# ══════════════════════════════════════════════════════════════════
#  设备游标（读侧：补发起点）
# ══════════════════════════════════════════════════════════════════

def device_cursor(conn: sqlite3.Connection, device_id: str,
                  conversation_id: str, *, uid: str = "") -> int:
    """该设备在该会话上的 `last_seq`（服务端自己记账的「已推到哪里」）。

    `uid` 必须给：device_id 是客户端自命名，跨账号可能撞名，不能只按它查。
    """
    if not device_id or not conversation_id:
        return 0
    row = conn.execute(
        "SELECT last_seq FROM device_cursors"
        " WHERE uid = ? AND device_id = ? AND conversation_id = ?",
        (uid, device_id, conversation_id)).fetchone()
    return int(row["last_seq"] or 0) if row else 0


def device_read_cursor(conn: sqlite3.Connection, device_id: str,
                       conversation_id: str, *, uid: str = "") -> int:
    """该设备在该会话上的 `last_read_seq`。"""
    if not device_id or not conversation_id:
        return 0
    row = conn.execute(
        "SELECT last_read_seq FROM device_cursors"
        " WHERE uid = ? AND device_id = ? AND conversation_id = ?",
        (uid, device_id, conversation_id)).fetchone()
    return int(row["last_read_seq"] or 0) if row else 0


def all_device_cursors(conn: sqlite3.Connection, device_id: str,
                       *, uid: str = "") -> dict:
    """一台设备的全部会话游标（`{conversation_id: {last_seq, last_read_seq}}`）。"""
    rows = conn.execute(
        "SELECT conversation_id, last_seq, last_read_seq FROM device_cursors"
        " WHERE uid = ? AND device_id = ?", (uid, device_id)).fetchall()
    return {r["conversation_id"]: {"last_seq": int(r["last_seq"] or 0),
                                   "last_read_seq": int(r["last_read_seq"] or 0)}
            for r in rows}


def message_page(conn: sqlite3.Connection, conversation_id: str, after_seq: int,
                 limit: int = REPLAY_BATCH_LIMIT, *,
                 exclude_sender_uid: str = "") -> list:
    """补发用的一页消息（`seq > after_seq`，按 seq 升序）。不校验参与者 —— 调用方先校验。

    `exclude_sender_uid`：**只补对端**（#11）。补发是「把错过的补给我」，
    把我自己发的消息回放给我自己既没有信息量，也会让客户端把自家消息当
    新入站再处理一遍（自己发的话又被当成别人说的话）。过滤放在 SQL 里 ⇒
    LIMIT / 分页语义不变（拿到的一页仍是「我方之外的下 N 条」），也不会
    因为一串自家消息把游标推进卡住。
    """
    limit = max(1, min(int(limit or REPLAY_BATCH_LIMIT), REPLAY_BATCH_LIMIT))
    sql = ("SELECT * FROM flute_messages WHERE unified_conv_id = ?"
           " AND seq IS NOT NULL AND seq > ?")
    args: list = [conversation_id, int(after_seq or 0)]
    if exclude_sender_uid:
        sql += " AND COALESCE(sender_uid, '') != ?"
        args.append(exclude_sender_uid)
    sql += " ORDER BY seq ASC LIMIT ?"
    args.append(limit)
    rows = conn.execute(sql, tuple(args)).fetchall()
    return [dict(r) for r in rows]


# ══════════════════════════════════════════════════════════════════
#  收 / 读的回执漏斗（设备级 + 账号级一次写全）
# ══════════════════════════════════════════════════════════════════

def note_device_delivery(conn: sqlite3.Connection, *, uid: str, device_id: str,
                         conversation_id: str, seq, state: str = "delivered") -> dict:
    """「这台设备已经收到/读到 seq」的唯一写口。

    一次写三处，缺一不可：

      * `device_cursors`  —— 设备级事实（`last_seq`；`read` 时连 `last_read_seq` 一起）
      * `receipts`        —— 账号级事实（任一设备 ack 即账号级 delivered；read 同）
      * `pending_deliveries` —— 账号级 delivered ⇒ 该会话 seq 之前的队列行出队

    🔴 「先写游标再出队」：反过来的话，出队成功而游标失败 ⇒ 那条消息再也不会
    被推到这台设备（它既不在队列里，也不在游标前）。游标只升不降，重复写安全。
    """
    import unified_messages as umsg
    import unified_model

    seq = int(seq or 0)
    if not uid or not conversation_id or seq <= 0:
        return {"uid": uid, "device_id": device_id,
                "conversation_id": conversation_id, "seq": seq,
                "delivered_seq": 0, "read_seq": 0, "drained": 0}
    cursor = unified_model.upsert_device_cursor(
        conn, device_id, conversation_id, last_seq=seq,
        last_read_seq=(seq if state == "read" else None), uid=uid)
    receipt = umsg.upsert_receipt(
        conn, conversation_id=conversation_id, uid=uid, seq=seq,
        state=("read" if state == "read" else "delivered"))
    drained = drop_through(conn, uid, conversation_id, seq)
    return {"uid": uid, "device_id": device_id,
            "conversation_id": conversation_id, "seq": seq,
            "delivered_seq": receipt["delivered_seq"],
            "read_seq": receipt["read_seq"],
            "device_last_seq": cursor["last_seq"],
            "device_last_read_seq": cursor["last_read_seq"],
            "drained": drained}


__all__ = [
    "REPLAY_BATCH_LIMIT", "MAX_ATTEMPTS", "PENDING_SCHEMA",
    "ensure_delivery_schema", "prune_orphans",
    "queue_key", "enqueue", "enqueue_message", "drop", "drop_through",
    "bump_attempt", "count_pending", "list_pending",
    "device_cursor", "device_read_cursor", "all_device_cursors", "message_page",
    "note_device_delivery",
]
