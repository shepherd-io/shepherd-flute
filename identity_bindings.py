"""外部身份绑定 · External identity → 牧笛 uid.

牧笛之前，「这个人」只存在于某个渠道里：飞书给的是 `ou_xxx`，Web 给的是用户名。
接入牧笛之后，「这个人」是 16 位 uid。两者之间必须有**一张显式的表**说清楚
「这个飞书号 = 这个 uid」—— 不靠 display_name（会重名、会改），不靠猜。

本模块只做四件事：绑、解、查、列。**不搬消息**：身份一旦成立，历史是否导入是
另一个决定；没有绑定，导入出来的东西也不知道该挂给谁。

铁律：

* 一个 `(channel, external_id)` 同时只能指向一个 uid（主键保证）；
* 一个 uid 可以有多条绑定（同一个人多个飞书号 / 飞书 + Web）；
* 绑定对象必须是**已存在且 active** 的账号 —— 不允许悬空绑定；
* 解绑 = 置 `revoked_at`，不删行：历史可追溯，重绑回同一个人。
"""

from __future__ import annotations

import re
import sqlite3

__all__ = [
    "BindingError", "normalize", "bind", "resolve", "resolve_uid",
    "for_uid", "unbind", "list_bindings",
]

_CHANNEL_RE = re.compile(r"^[a-z][a-z0-9_-]{1,31}$")
_EXTERNAL_MAX = 128


class BindingError(ValueError):
    """绑定层错误（带机器可读 code，HTTP 层直接映射状态码）。"""

    def __init__(self, message: str, *, code: str = "invalid", status: int = 400):
        super().__init__(message)
        self.code = code
        self.status = status


def normalize(channel: str, external_id: str) -> tuple:
    """渠道小写、外部 id 去空白；形状不合格直接拒绝（不猜、不修正）。"""
    ch = str(channel or "").strip().lower()
    if not _CHANNEL_RE.match(ch):
        raise BindingError(f"非法 channel：{channel!r}", code="invalid_channel")
    ext = str(external_id or "").strip()
    if not ext or len(ext) > _EXTERNAL_MAX:
        raise BindingError(f"非法 external_id：{external_id!r}",
                           code="invalid_external_id")
    if any(c.isspace() for c in ext):
        raise BindingError("external_id 不能含空白", code="invalid_external_id")
    return ch, ext


def bind(conn: sqlite3.Connection, channel: str, external_id: str, uid: str,
         *, label: str = "", created_by: str = "", allow_move: bool = False) -> dict:
    """把外部身份绑到 uid（幂等）。

    `allow_move=False` 时，已绑定到**另一个** uid 的身份会被拒绝 —— 静默改绑
    等于把一个人的历史悄悄挪给别人，必须由调用方显式表达意图。
    """
    ch, ext = normalize(channel, external_id)
    uid = str(uid or "").strip().upper()
    if not uid:
        raise BindingError("uid 不能为空", code="uid_required")

    account = conn.execute(
        "SELECT uid, handle, display_name, status FROM accounts WHERE uid = ?",
        (uid,)).fetchone()
    if not account:
        raise BindingError(f"账号不存在：{uid}", code="account_not_found", status=404)
    if (account["status"] or "active") != "active":
        raise BindingError(f"账号已停用：{uid}", code="account_inactive", status=409)

    row = conn.execute(
        "SELECT uid, revoked_at FROM account_bindings"
        " WHERE channel = ? AND external_id = ?", (ch, ext)).fetchone()
    if row and row["uid"] != uid:
        if row["revoked_at"] is None and not allow_move:
            raise BindingError(
                f"{ch}:{ext} 已绑定到 {row['uid']}；改绑需显式 allow_move",
                code="already_bound", status=409)

    conn.execute(
        "INSERT INTO account_bindings"
        " (channel, external_id, uid, label, created_by, revoked_at)"
        " VALUES (?, ?, ?, ?, ?, NULL)"
        " ON CONFLICT(channel, external_id) DO UPDATE SET"
        "  uid = excluded.uid, label = excluded.label,"
        "  created_by = excluded.created_by, revoked_at = NULL,"
        "  updated_at = datetime('now','localtime')",
        (ch, ext, uid, str(label or "")[:128], str(created_by or "")[:64]))
    return {
        "channel": ch, "external_id": ext, "uid": uid,
        "handle": account["handle"], "display_name": account["display_name"],
        "created": row is None, "moved": bool(row and row["uid"] != uid),
    }


def resolve(conn: sqlite3.Connection, channel: str, external_id: str):
    """外部身份 → 账号；未绑定/已解绑 → None（调用方决定拒绝还是建号）。"""
    ch, ext = normalize(channel, external_id)
    row = conn.execute(
        "SELECT b.uid, b.label, b.created_at, a.handle, a.display_name, a.kind,"
        " a.status FROM account_bindings b JOIN accounts a ON a.uid = b.uid"
        " WHERE b.channel = ? AND b.external_id = ? AND b.revoked_at IS NULL",
        (ch, ext)).fetchone()
    if not row:
        return None
    return {"channel": ch, "external_id": ext, "uid": row["uid"],
            "handle": row["handle"], "display_name": row["display_name"],
            "kind": row["kind"], "label": row["label"],
            "bound_at": row["created_at"]}


def resolve_uid(conn: sqlite3.Connection, channel: str, external_id: str):
    """只要 uid 的简版（热路径用）。"""
    hit = resolve(conn, channel, external_id)
    return hit["uid"] if hit else None


def for_uid(conn: sqlite3.Connection, uid: str) -> list:
    """这个账号在哪些渠道有身份（解绑的也列，带 revoked_at）。"""
    rows = conn.execute(
        "SELECT channel, external_id, label, created_at, revoked_at"
        " FROM account_bindings WHERE uid = ? ORDER BY channel, external_id",
        (str(uid or "").strip().upper(),)).fetchall()
    return [dict(r) for r in rows]


def unbind(conn: sqlite3.Connection, channel: str, external_id: str) -> bool:
    """解绑（软删）：历史保留，重绑回同一个人即可续上。返回是否真的解绑了一行。"""
    ch, ext = normalize(channel, external_id)
    cur = conn.execute(
        "UPDATE account_bindings SET revoked_at = datetime('now','localtime'),"
        " updated_at = datetime('now','localtime')"
        " WHERE channel = ? AND external_id = ? AND revoked_at IS NULL", (ch, ext))
    return bool(cur.rowcount)


def list_bindings(conn: sqlite3.Connection, *, channel: str = "",
                  include_revoked: bool = False) -> list:
    """列绑定（运维面用；默认只列生效中的）。"""
    sql = ("SELECT b.channel, b.external_id, b.uid, b.label, b.created_at,"
           " b.revoked_at, a.handle, a.display_name"
           " FROM account_bindings b LEFT JOIN accounts a ON a.uid = b.uid")
    where, params = [], []
    if channel:
        where.append("b.channel = ?")
        params.append(str(channel).strip().lower())
    if not include_revoked:
        where.append("b.revoked_at IS NULL")
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY b.channel, b.external_id"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]
