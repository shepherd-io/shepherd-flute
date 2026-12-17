#!/usr/bin/env python3
"""一次性注册邀请（per-human single-use invite）—— identity / onboarding API.

真源：GitHub issue #14（`POST /api/v1/invites`）。

与存量静态邀请码（`FLUTE_INVITE_CODE` / 仓库根 `.invite_code`）的分工：

* **静态码**：全局共享、可重复使用，今天的行为**逐字不变**（兼容通道）。
* **一次性邀请**：按人类 `for_uid` 签发，带过期时间，落库**只存 sha256**，
  消费时用一条原子 `UPDATE` 抢行 —— 并发两次只有一个能拿到行（另一个 0 行）。

三条纪律（写在这里防回归）：

1. 明文邀请码只在签发响应里出现一次；数据库只有 `code_hash`，日志不打印明文。
2. 消费必须原子：`UPDATE ... WHERE code_hash=? AND used_at IS NULL AND
   revoked_at IS NULL AND expires_at > now`，只有 `rowcount == 1` 才算成功。
3. 领域：`for_uid`（签发给谁）与 `used_by_uid`（谁注册用了它）都记账，用于审计；
   注册时牧笛尚不知道人类-智能体归属关系，因此**不做**硬性归属拦截（issue §5）。
"""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone


#: 邀请码前缀与默认/边界参数（issue #14）
INVITE_PREFIX = "xli_"
DEFAULT_TTL_MINUTES = 15
MIN_TTL_MINUTES = 1
MAX_TTL_MINUTES = 1440
MAX_ACTIVE_PER_UID = 3
MAX_NOTE_CHARS = 500

#: 时间格式：ISO-8601 UTC，秒级，带 Z（可字典序比较，响应与库里同格式）
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

#: 唯一真源 DDL（db.ensure_schema 只调用 ensure_schema，不另抄一份）
SCHEMA = """
-- 一次性注册邀请：一行 = 一枚签发出去的邀请码
--   code_hash   明文码的 sha256（明文只在签发响应里出现一次，永不落库）
--   for_uid     签发给哪个人类账号（审计用，不参与注册鉴权）
--   used_by_uid 实际用这枚码注册出来的账号 uid（审计用）
--   used_at / revoked_at 为 NULL 表示尚未使用 / 尚未撤销
CREATE TABLE IF NOT EXISTS invites (
    invite_id    TEXT PRIMARY KEY,
    code_hash    TEXT NOT NULL UNIQUE,
    for_uid      TEXT NOT NULL,
    note         TEXT DEFAULT '',
    created_at   TEXT NOT NULL,
    expires_at   TEXT NOT NULL,
    used_at      TEXT,
    used_by_uid  TEXT,
    revoked_at   TEXT
);

CREATE INDEX IF NOT EXISTS idx_invites_for_uid
    ON invites(for_uid, created_at);

CREATE INDEX IF NOT EXISTS idx_invites_active
    ON invites(for_uid, used_at, revoked_at, expires_at);
"""


class InviteError(Exception):
    """邀请领域错误基类；`status` / `code` 供 HTTP 层直接映射。"""

    status = 400
    code = "invite_error"

    def __init__(self, message: str, *, code: str | None = None, status: int | None = None):
        super().__init__(message)
        if code:
            self.code = code
        if status:
            self.status = status


class InviteLimitReached(InviteError):
    status = 429
    code = "invite_limit_reached"


class InviteNotFound(InviteError):
    status = 404
    code = "invite_not_found"


class InviteAlreadyUsed(InviteError):
    status = 409
    code = "invite_already_used"


# ══════════════════════════════════════════════════════════════════
#  连接 / 建表 / 时间
# ══════════════════════════════════════════════════════════════════

def _get_conn(conn=None):
    """复用调用方连接，否则从 db.get_connection() 取（WAL + busy_timeout）。"""
    if conn is not None:
        if conn.row_factory is None:
            conn.row_factory = sqlite3.Row
        return conn, False
    import db
    return db.get_connection(), True


def ensure_schema(conn: sqlite3.Connection) -> None:
    """建表 + 建索引（幂等）。由 `db.ensure_schema()` 在启动期调用。"""
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    conn.commit()


def _utc_now(now: datetime | str | None = None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, datetime):
        return now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    # 允许测试传 ISO 字符串（带 Z 或 +00:00）
    text = str(now).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def iso_time(now: datetime | str | None = None) -> str:
    """统一 UTC ISO 时间（`2026-12-17T09:00:00Z`）。"""
    return _utc_now(now).astimezone(timezone.utc).strftime(TIME_FORMAT)


# ══════════════════════════════════════════════════════════════════
#  校验 / 生成 / 哈希
# ══════════════════════════════════════════════════════════════════

def normalize_ttl_minutes(raw) -> int:
    """`ttl_minutes`：缺省 15；必须是 1–1440 的整数（越界/坏值 400）。"""
    if raw is None or raw == "":
        return DEFAULT_TTL_MINUTES
    if isinstance(raw, bool):
        raise InviteError("ttl_minutes 必须是 1–1440 的整数", code="invalid_ttl")
    if isinstance(raw, float):
        if not raw.is_integer():
            raise InviteError("ttl_minutes 必须是 1–1440 的整数", code="invalid_ttl")
        value = int(raw)
    else:
        try:
            value = int(str(raw).strip())
        except (TypeError, ValueError):
            raise InviteError("ttl_minutes 必须是 1–1440 的整数", code="invalid_ttl") from None
    if value < MIN_TTL_MINUTES or value > MAX_TTL_MINUTES:
        raise InviteError(
            f"ttl_minutes 取值 {MIN_TTL_MINUTES}–{MAX_TTL_MINUTES}（收到 {value}）",
            code="invalid_ttl",
        )
    return value


def hash_code(code: str) -> str:
    """明文码的 sha256 —— 库里只存这个值。"""
    return hashlib.sha256(str(code).encode("utf-8")).hexdigest()


def new_code() -> str:
    """生成一次性邀请码明文：`xli_` + URL-safe 随机串。"""
    return INVITE_PREFIX + secrets.token_urlsafe(24)


def new_invite_id() -> str:
    return "inv_" + secrets.token_hex(8)


def _clip_note(note) -> str:
    return str(note or "").strip()[:MAX_NOTE_CHARS]


# ══════════════════════════════════════════════════════════════════
#  写：签发 / 消费 / 撤销
# ══════════════════════════════════════════════════════════════════

def issue_invite(for_uid: str, *, ttl_minutes=DEFAULT_TTL_MINUTES, note="",
                 now: datetime | str | None = None, conn=None) -> dict:
    """签发一枚一次性邀请。

    返回 `{invite, invite_id, for_uid, expires_at, single_use: True}` —— `invite`
    明文只在这里出现一次，库里只留 sha256。

    同一 `for_uid` 的「活跃未用」上限 `MAX_ACTIVE_PER_UID`（3）：`BEGIN IMMEDIATE`
    串行化「计数 + 插入」，并发签发不会超额。
    """
    ttl = normalize_ttl_minutes(ttl_minutes)
    current = _utc_now(now)
    now_s = iso_time(current)
    expires_s = iso_time(current + timedelta(minutes=ttl))
    db_conn, own = _get_conn(conn)
    try:
        db_conn.execute("BEGIN IMMEDIATE")
        active = db_conn.execute(
            "SELECT COUNT(*) AS n FROM invites WHERE for_uid = ?"
            " AND used_at IS NULL AND revoked_at IS NULL AND expires_at > ?",
            (for_uid, now_s),
        ).fetchone()["n"]
        if active >= MAX_ACTIVE_PER_UID:
            db_conn.rollback()
            raise InviteLimitReached(
                f"for_uid {for_uid} 的活跃未用邀请已达上限 {MAX_ACTIVE_PER_UID}，"
                "请先使用或撤销旧邀请"
            )

        for _ in range(3):
            code = new_code()
            invite_id = new_invite_id()
            try:
                db_conn.execute(
                    "INSERT INTO invites (invite_id, code_hash, for_uid, note,"
                    " created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (invite_id, hash_code(code), for_uid, _clip_note(note),
                     now_s, expires_s),
                )
                db_conn.commit()
                return {
                    "invite": code,
                    "invite_id": invite_id,
                    "for_uid": for_uid,
                    "expires_at": expires_s,
                    "single_use": True,
                }
            except sqlite3.IntegrityError:
                # 理论上的 id / hash 撞车：重新生成再插
                db_conn.execute("ROLLBACK")
                db_conn.execute("BEGIN IMMEDIATE")
        db_conn.rollback()
        raise InviteError("邀请码生成冲突，请重试", code="invite_generation_failed", status=500)
    finally:
        if own:
            db_conn.close()


def consume_invite(code: str, *, used_by_uid: str = "",
                   now: datetime | str | None = None, conn=None) -> bool:
    """原子消费一枚一次性邀请。

    唯一判据 = 这条 UPDATE 影响的**行数恰好为 1**：

        UPDATE invites SET used_at=?, used_by_uid=?
         WHERE code_hash=? AND used_at IS NULL AND revoked_at IS NULL
           AND expires_at > now

    并发两次只有一个能拿到写锁并改到 1 行；另一个 `rowcount == 0` ⇒ 拒绝。
    过期 / 已撤销 / 已使用 / 不存在的码同样 0 行 ⇒ 返回 False。
    调用方只需照旧报 403，不回显码，也不区分具体失败原因。
    """
    if not code:
        return False
    now_s = iso_time(now)
    db_conn, own = _get_conn(conn)
    try:
        cur = db_conn.execute(
            "UPDATE invites SET used_at = ?, used_by_uid = ?"
            " WHERE code_hash = ? AND used_at IS NULL AND revoked_at IS NULL"
            " AND expires_at > ?",
            (now_s, used_by_uid or "", hash_code(code), now_s),
        )
        db_conn.commit()
        return cur.rowcount == 1
    finally:
        if own:
            db_conn.close()


def revoke_invite(invite_id: str, *, now: datetime | str | None = None,
                  conn=None) -> dict:
    """撤销一枚**未使用**邀请：置 `revoked_at`（不删行，可审计）。

    不存在 ⇒ 404；已使用 ⇒ 409；已撤销 ⇒ 幂等返回 200（`already_revoked: true`）。
    """
    now_s = iso_time(now)
    db_conn, own = _get_conn(conn)
    try:
        cur = db_conn.execute(
            "UPDATE invites SET revoked_at = ?"
            " WHERE invite_id = ? AND used_at IS NULL AND revoked_at IS NULL",
            (now_s, invite_id),
        )
        db_conn.commit()
        if cur.rowcount == 1:
            return {"invite_id": invite_id, "revoked": True, "revoked_at": now_s}
        row = db_conn.execute(
            "SELECT invite_id, used_at, revoked_at FROM invites WHERE invite_id = ?",
            (invite_id,),
        ).fetchone()
        if row is None:
            raise InviteNotFound(f"邀请 {invite_id} 不存在")
        if row["used_at"] is not None:
            raise InviteAlreadyUsed(f"邀请 {invite_id} 已使用，不能撤销")
        return {"invite_id": invite_id, "revoked": True,
                "revoked_at": row["revoked_at"], "already_revoked": True}
    finally:
        if own:
            db_conn.close()


# ══════════════════════════════════════════════════════════════════
#  读：元数据列表（绝不含明文 / 哈希）
# ══════════════════════════════════════════════════════════════════

def _status_of(row, now_s: str) -> str:
    if row["revoked_at"] is not None:
        return "revoked"
    if row["used_at"] is not None:
        return "used"
    if (row["expires_at"] or "") <= now_s:
        return "expired"
    return "active"


def invite_metadata(row, now: datetime | str | None = None) -> dict:
    now_s = iso_time(now)
    return {
        "invite_id": row["invite_id"],
        "for_uid": row["for_uid"],
        "note": row["note"] or "",
        "created_at": row["created_at"],
        "expires_at": row["expires_at"],
        "used_at": row["used_at"],
        "used_by_uid": row["used_by_uid"],
        "revoked_at": row["revoked_at"],
        "status": _status_of(row, now_s),
        "single_use": True,
    }


def list_invites(for_uid: str | None = None, *, now: datetime | str | None = None,
                 conn=None) -> list[dict]:
    """列出邀请元数据（不含 `code_hash` / 明文）。可按 `for_uid` 过滤。"""
    db_conn, own = _get_conn(conn)
    try:
        sql = (
            "SELECT invite_id, for_uid, note, created_at, expires_at,"
            " used_at, used_by_uid, revoked_at FROM invites"
        )
        params = []
        if for_uid:
            sql += " WHERE for_uid = ?"
            params.append(for_uid)
        sql += " ORDER BY created_at DESC, invite_id DESC"
        rows = db_conn.execute(sql, params).fetchall()
        return [invite_metadata(row, now) for row in rows]
    finally:
        if own:
            db_conn.close()


__all__ = [
    "DEFAULT_TTL_MINUTES", "MAX_ACTIVE_PER_UID", "MIN_TTL_MINUTES",
    "MAX_TTL_MINUTES", "SCHEMA", "InviteError", "InviteLimitReached",
    "InviteNotFound", "InviteAlreadyUsed", "ensure_schema", "iso_time",
    "normalize_ttl_minutes", "hash_code", "new_code", "new_invite_id",
    "issue_invite", "consume_invite", "revoke_invite", "list_invites",
    "invite_metadata",
]
