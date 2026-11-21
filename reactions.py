#!/usr/bin/env python3
"""表情回应（reaction）—— 与 `flute_messages` 同库的独立表

设计真源：`Obsidian/🎨 设计部/牧笛对齐飞书-换行与工具过程可见-设计方案.md` §七。

三条铁律（写进代码而不是只写进文档）：

1. **只做加法**：`message_reactions` 是独立表，**不动** `flute_messages`、
   不占 `seq`、不进 A2A 状态机。表情是「过程面」，消息是「内容面」。
2. **服务端负责自动回执**：`👀` 的两个时刻（投递状态变更、对端消息落库）
   服务端本来就有精确事实，让 Hermes / Shepherd 两套适配器各复述一遍是
   重复事实源，且智能体崩溃会留脏数据。所以这里只写库，不改适配器。
3. **A2A 门禁**：会话里没有任何人（两个参与者都是 agent）⇒ 一律不写、不推。
   表情是给人看的，A2A 会话没有观众（设计 §7.5）。

生命周期（`uid='system'`、`emoji=👀`）：

    加  人类 → 智能体的消息 `delivery_status` 由 pending 变 delivered
    删  同会话出现「sender = 对端智能体 且 seq > 该消息 seq」的消息
    兜底 TTL 10 分钟强制清理（智能体不回复时不能永远挂着）

⚠️ 门禁判据的实现口径：设计写「会话对端 `accounts.kind='human'`」。从**人类
客户端**看，对端恰恰是 agent —— 逐字照做会把唯一有观众的场景挡在门外。
本模块按**同一意图**落地为「会话里存在人类参与者」（等价于「不是 A2A」），
验收标准里的「A2A 会话 events.db 中无 reaction 事件」由这条判据保证。
"""

from __future__ import annotations

import os
import sqlite3
import time

#: 系统回执的固定 uid（与真实账号不会撞：uid 是 16 位大写字母数字）
SYSTEM_UID = "system"

SOURCE_USER = "user"
SOURCE_SYSTEM = "system"

#: 回执表情（可配；默认 👌 = 「收到 / got it」）
SYSTEM_EMOJI = (os.environ.get("FLUTE_RECEIPT_EMOJI") or "👌").strip() or "👌"

#: TTL（分钟）：智能体不回复时的兜底。0 或负数 ⇒ 关闭兜底
TTL_MINUTES = float(os.environ.get("FLUTE_RECEIPT_TTL_MINUTES") or "10")

#: 人类可加的表情（与前端面板一致；`FLUTE_REACTION_EMOJIS` 可覆盖，空格/逗号分隔）
_DEFAULT_USER_EMOJIS = ("👍", "❤️", "😂", "😮", "😢", "🎉")


def _parse_emojis(raw: str) -> tuple:
    parts = [p for p in (raw or "").replace(",", " ").split() if p]
    return tuple(parts)


USER_EMOJIS = _parse_emojis(os.environ.get("FLUTE_REACTION_EMOJIS") or "") or _DEFAULT_USER_EMOJIS

#: 单个表情的码点上限（`❤️` 是 2 个码点，簇表情也不会超过 8）
MAX_EMOJI_CHARS = 8


SCHEMA = """
-- 表情回应：一行 = 「某人给某条消息加了某个表情」
--   msg_id   flute_messages.id（数值行号；外键式弱引用，消息删了由巡检清）
--   uid      谁加的；系统回执固定 'system'
--   source   user | system —— 同键隔离，聚合时可按来源分开展示
CREATE TABLE IF NOT EXISTS message_reactions (
    msg_id     INTEGER NOT NULL,
    uid        TEXT NOT NULL,
    emoji      TEXT NOT NULL,
    source     TEXT NOT NULL DEFAULT 'user',
    created_at TEXT NOT NULL,
    PRIMARY KEY (msg_id, uid, emoji)
);
CREATE INDEX IF NOT EXISTS idx_message_reactions_msg
    ON message_reactions(msg_id);
CREATE INDEX IF NOT EXISTS idx_message_reactions_source
    ON message_reactions(source, created_at);
"""


class InvalidEmoji(ValueError):
    """表情不合法（形状 / 白名单）。server 侧翻成 400。"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    """建表（幂等）。由 `db.ensure_schema()` 与测试夹具调用。"""
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    conn.commit()


# ══════════════════════════════════════════════════════════════════
#  形状校验
# ══════════════════════════════════════════════════════════════════

def normalize_emoji(value, *, source: str = SOURCE_USER) -> str:
    """`emoji` 入参校验：去空白、限长、人类侧限白名单。"""
    emoji = str(value or "").strip()
    if not emoji:
        raise InvalidEmoji("emoji 必填")
    if len(emoji) > MAX_EMOJI_CHARS:
        raise InvalidEmoji(f"emoji 过长（上限 {MAX_EMOJI_CHARS} 个字符）")
    if any(ch.isspace() or ord(ch) < 0x20 for ch in emoji):
        raise InvalidEmoji("emoji 不能含空白或控制字符")
    if source == SOURCE_USER and emoji not in USER_EMOJIS:
        raise InvalidEmoji(f"不支持的表情（可选：{' '.join(USER_EMOJIS)}）")
    return emoji


def _missing_table(exc: sqlite3.OperationalError) -> bool:
    """老库还没建 `message_reactions`（未跑 `ensure_schema`）⇒ 表情面降级为空。

    只吞「表不存在」这一种；写锁冲突等真实故障必须原样上抛（否则会把一次
    可重试的冲突变成一条静默丢掉的账）。
    """
    return "no such table" in str(exc).lower()


def _now() -> str:
    """与 `flute_messages.created_at` 同一格式（本地时间，秒级）。"""
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


# ══════════════════════════════════════════════════════════════════
#  会话门禁
# ══════════════════════════════════════════════════════════════════

def conversation_kinds(conn: sqlite3.Connection, conversation_id: str) -> set:
    """会话两个参与者的 `accounts.kind`（查不到 ⇒ 空集）。"""
    conversation_id = (conversation_id or "").strip()
    if not conversation_id:
        return set()
    rows = conn.execute(
        "SELECT a.kind AS kind FROM conversations c"
        " JOIN accounts a ON a.uid IN (c.participant_lo, c.participant_hi)"
        " WHERE c.conversation_id = ?", (conversation_id,)).fetchall()
    return {(r["kind"] or "") for r in rows}


def conversation_has_human(conn: sqlite3.Connection, conversation_id: str) -> bool:
    """会话里有人 ⇒ 表情面可用（A2A = 两个人之外的一切）。"""
    return "human" in conversation_kinds(conn, conversation_id)


def is_a2a(conn: sqlite3.Connection, conversation_id: str) -> bool:
    """A2A 会话（参与者全是 agent）⇒ 不写、不推任何表情事件。"""
    kinds = conversation_kinds(conn, conversation_id)
    return bool(kinds) and "human" not in kinds


# ══════════════════════════════════════════════════════════════════
#  写：人类手动加 / 取消
# ══════════════════════════════════════════════════════════════════

def add(conn: sqlite3.Connection, *, msg_id, uid: str, emoji,
        source: str = SOURCE_USER) -> bool:
    """加一个表情（幂等：同 (msg, uid, emoji) 只一行）。返回是否**新插入**。"""
    emoji = normalize_emoji(emoji, source=source)
    uid = (uid or "").strip()
    if not uid:
        raise ValueError("uid 不能为空")
    cur = conn.execute(
        "INSERT OR IGNORE INTO message_reactions (msg_id, uid, emoji, source, created_at)"
        " VALUES (?, ?, ?, ?, ?)",
        (int(msg_id), uid, emoji, source, _now()))
    return int(cur.rowcount or 0) > 0


def remove(conn: sqlite3.Connection, *, msg_id, uid: str, emoji) -> bool:
    """取消自己加的表情。返回是否真的删掉了（没加过 ⇒ False，不报错）。"""
    emoji = normalize_emoji(emoji, source=SOURCE_USER)
    uid = (uid or "").strip()
    if not uid:
        raise ValueError("uid 不能为空")
    cur = conn.execute(
        "DELETE FROM message_reactions WHERE msg_id = ? AND uid = ? AND emoji = ?"
        " AND source = ?", (int(msg_id), uid, emoji, SOURCE_USER))
    return int(cur.rowcount or 0) > 0


# ══════════════════════════════════════════════════════════════════
#  读：聚合给 payload
# ══════════════════════════════════════════════════════════════════

def _emoji_order(item: dict) -> tuple:
    """展示顺序：系统回执在前，然后按前端的固定顺序，未知表情排最后。"""
    emoji = item.get("emoji") or ""
    if emoji == SYSTEM_EMOJI:
        return (0, 0, emoji)
    if emoji in USER_EMOJIS:
        return (1, USER_EMOJIS.index(emoji), emoji)
    return (2, 0, emoji)


def for_messages(conn: sqlite3.Connection, msg_ids, uid: str = "") -> dict:
    """批量聚合：`{row_id: [{emoji, count, mine, system}]}`（每条消息一个数组）。

    一次查询覆盖整页消息 —— 不按消息逐条回表（一页 200 条就是 200 次查询）。
    `mine` 由当前 uid 判定；`system=True` 表示这条表情里有服务端回执。
    """
    ids = sorted({int(i) for i in (msg_ids or []) if i is not None})
    out: dict = {i: [] for i in ids}
    if not ids:
        return out
    placeholders = ",".join("?" * len(ids))
    try:
        rows = conn.execute(
            "SELECT msg_id, emoji, uid, source FROM message_reactions"
            f" WHERE msg_id IN ({placeholders})"
            " ORDER BY created_at ASC, rowid ASC", ids).fetchall()
    except sqlite3.OperationalError as exc:      # 老库未建表 ⇒ 空表情（不炸读接口）
        if _missing_table(exc):
            return out
        raise
    buckets: dict = {}
    for row in rows:
        key = int(row["msg_id"])
        agg = buckets.setdefault(key, {})
        item = agg.setdefault(row["emoji"], {"emoji": row["emoji"], "count": 0,
                                             "mine": False, "system": False})
        item["count"] += 1
        if uid and (row["uid"] or "") == uid:
            item["mine"] = True
        if (row["source"] or "") == SOURCE_SYSTEM:
            item["system"] = True
    for key, agg in buckets.items():
        out[key] = sorted(agg.values(), key=_emoji_order)
    return out


def event_item(*, message_id, client_msg_id, seq, conversation_id, emoji,
                source, action) -> dict:
    """事件 payload 的统一形状（设计 §7.5：`{msg_id, emoji, action, source}`）。

    设计里的 `msg_id` 指 `flute_messages.id`（数值）。但**客户端认的是 ULID
    `msg_id` 列**（气泡的去重键就是它），所以这里两个都给：`msg_id` 走客户端的
    ULID，`message_id` 是数值行号（排错与老客户端兜底用），另加 `seq` 让
    没有 ULID 的历史消息也能定位。
    """
    return {"msg_id": client_msg_id or "",
            "message_id": int(message_id) if message_id is not None else None,
            "seq": int(seq) if seq is not None else None,
            "conversation_id": conversation_id or "",
            "emoji": emoji,
            "action": action,
            "source": source}


def event_payload(item: dict) -> dict:
    """把内部条目转成事件账本的 payload（去掉内部字段，保持设计形状）。"""
    return {"msg_id": item.get("msg_id") or "",
            "message_id": item.get("message_id"),
            "seq": item.get("seq"),
            "emoji": item.get("emoji") or "",
            "action": item.get("action") or "",
            "source": item.get("source") or ""}


# ══════════════════════════════════════════════════════════════════
#  自动回执（system 👀）：加 / 删 / TTL
# ══════════════════════════════════════════════════════════════════

def add_receipts(conn: sqlite3.Connection, msg_row_ids) -> list:
    """给「人类 → 智能体」的消息插 `system 👀`。返回**新插入**的条目（含事件所需字段）。

    只对这类消息插：
      · 发送方是 `accounts.kind='human'`
      · 对端是 `accounts.kind='agent'`（人才会等智能体的回复）
      · 有统一会话 id 与 seq（A2A 状态机之外的老消息没有）
    幂等：`(msg_id, 'system', '👀')` 已存在 ⇒ 不重复插、不重复发事件。
    """
    ids = sorted({int(i) for i in (msg_row_ids or []) if i})
    if not ids:
        return []
    placeholders = ",".join("?" * len(ids))
    rows = conn.execute(
        "SELECT m.id AS row_id, m.msg_id AS client_msg_id, m.seq AS seq,"
        " m.unified_conv_id AS conversation_id, m.sender_uid AS sender_uid,"
        " sa.kind AS sender_kind, ta.kind AS peer_kind"
        " FROM flute_messages m"
        " LEFT JOIN conversations c ON c.conversation_id = m.unified_conv_id"
        " LEFT JOIN accounts sa ON sa.uid = m.sender_uid"
        " LEFT JOIN accounts ta ON ta.uid = CASE"
        "   WHEN c.participant_lo = m.sender_uid THEN c.participant_hi"
        "   ELSE c.participant_lo END"
        f" WHERE m.id IN ({placeholders})", ids).fetchall()
    out = []
    for row in rows:
        if (row["sender_kind"] or "") != "human":
            continue
        if (row["peer_kind"] or "") != "agent":
            continue
        if not (row["conversation_id"] or "") or row["seq"] is None:
            continue
        try:
            inserted = add(conn, msg_id=row["row_id"], uid=SYSTEM_UID,
                           emoji=SYSTEM_EMOJI, source=SOURCE_SYSTEM)
        except sqlite3.OperationalError as exc:   # 老库未建表 ⇒ 回执面整体降级
            if _missing_table(exc):
                return out
            raise
        if not inserted:
            continue
        out.append(event_item(
            message_id=row["row_id"], client_msg_id=row["client_msg_id"],
            seq=row["seq"], conversation_id=row["conversation_id"],
            emoji=SYSTEM_EMOJI, source=SOURCE_SYSTEM, action="add"))
    return out


def clear_receipts(conn: sqlite3.Connection, *, conversation_id: str,
                   sender_uid: str, seq) -> list:
    """对端智能体说话了 ⇒ 撤掉它之前那些消息上的 `system 👀`。返回撤掉的条目。

    判据与设计逐字一致：同会话、`sender` 是对端 agent、`seq` 大于待撤消息的 seq。
    发送方不是 agent（人自己又发了一条）⇒ **不撤**（回执要等智能体的正式回复）。
    """
    conversation_id = (conversation_id or "").strip()
    sender_uid = (sender_uid or "").strip()
    try:
        seq = int(seq)
    except (TypeError, ValueError):
        return []
    if not conversation_id or not sender_uid or seq <= 0:
        return []
    kind_row = conn.execute(
        "SELECT kind FROM accounts WHERE uid = ?", (sender_uid,)).fetchone()
    if kind_row is None or (kind_row["kind"] or "") != "agent":
        return []
    try:
        targets = conn.execute(
            "SELECT r.msg_id AS row_id, r.emoji AS emoji, r.uid AS uid,"
            " m.msg_id AS client_msg_id, m.seq AS seq,"
            " m.unified_conv_id AS conversation_id"
            " FROM message_reactions r JOIN flute_messages m ON m.id = r.msg_id"
            " WHERE r.source = 'system' AND m.unified_conv_id = ?"
            "   AND m.seq IS NOT NULL AND m.seq < ? AND m.sender_uid <> ?",
            (conversation_id, seq, sender_uid)).fetchall()
    except sqlite3.OperationalError as exc:      # 老库未建表 ⇒ 回执面整体降级
        if _missing_table(exc):
            return []
        raise
    if not targets:
        return []
    conn.executemany(
        "DELETE FROM message_reactions WHERE msg_id = ? AND uid = ? AND emoji = ?",
        [(t["row_id"], t["uid"], t["emoji"]) for t in targets])
    return [event_item(
        message_id=t["row_id"], client_msg_id=t["client_msg_id"], seq=t["seq"],
        conversation_id=t["conversation_id"] or conversation_id,
        emoji=t["emoji"], source=SOURCE_SYSTEM, action="remove") for t in targets]


def prune_expired(conn: sqlite3.Connection, minutes=None) -> list:
    """TTL 兜底：删掉超过 `minutes` 分钟仍挂着的 `system` 表情。返回删掉的条目。

    只清 `source='system'` —— 人类手动加的表情是用户的表达，不该被定时清掉。
    """
    span = TTL_MINUTES if minutes is None else float(minutes)
    if span <= 0:
        return []
    cutoff = time.strftime("%Y-%m-%d %H:%M:%S",
                           time.localtime(time.time() - span * 60))
    try:
        rows = conn.execute(
            "SELECT r.msg_id AS row_id, r.emoji AS emoji, r.uid AS uid,"
            " m.msg_id AS client_msg_id, m.seq AS seq,"
            " m.unified_conv_id AS conversation_id"
            " FROM message_reactions r LEFT JOIN flute_messages m ON m.id = r.msg_id"
            " WHERE r.source = 'system' AND r.created_at < ?", (cutoff,)).fetchall()
    except sqlite3.OperationalError as exc:      # 老库未建表 ⇒ 巡检空转
        if _missing_table(exc):
            return []
        raise
    if not rows:
        return []
    conn.executemany(
        "DELETE FROM message_reactions WHERE msg_id = ? AND uid = ? AND emoji = ?",
        [(r["row_id"], r["uid"], r["emoji"]) for r in rows])
    out = []
    for row in rows:
        conv = row["conversation_id"] or ""
        if not conv:
            continue                    # 消息行已被清理：删掉即可，不必发事件
        out.append(event_item(
            message_id=row["row_id"], client_msg_id=row["client_msg_id"],
            seq=row["seq"], conversation_id=conv, emoji=row["emoji"],
            source=SOURCE_SYSTEM, action="remove"))
    return out


__all__ = [
    "SYSTEM_UID", "SOURCE_USER", "SOURCE_SYSTEM", "SYSTEM_EMOJI", "TTL_MINUTES",
    "USER_EMOJIS", "MAX_EMOJI_CHARS", "SCHEMA", "InvalidEmoji",
    "ensure_schema", "normalize_emoji",
    "conversation_kinds", "conversation_has_human", "is_a2a",
    "add", "remove", "for_messages", "event_payload", "event_item",
    "add_receipts", "clear_receipts", "prune_expired",
]
