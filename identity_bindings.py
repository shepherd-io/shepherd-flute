"""外部身份绑定 · External identity claim → 牧笛 uid.

牧笛之前，「这个人」只存在于某个渠道里：飞书给的是 `ou_xxx` / `on_xxx`，Web 给的是
用户名。接入牧笛之后，「这个人」是 16 位 uid。两者之间必须有**一张显式的表**说清楚
「这个渠道里的这个标识 = 这个 uid」—— 不靠 display_name（会重名、会改），不靠猜。

本模块只做五件事：绑、解、查、列、记「认不出」。**不搬消息**：身份一旦成立，历史
是否导入是另一个决定；没有绑定，导入出来的东西也不知道该挂给谁。

为什么绑定键是 `(channel, claim, external_id)` 而不是 `(channel, external_id)`：
同一个渠道里，一个人往往有**多级标识** —— 飞书 `union_id`（租户级，跨应用稳定）、
`open_id`（应用级）、本地 `username`（本地）。只拿一个 external_id 做主键，
「同一拨人的第二、第三个标识」就没有位置可放，只能靠人记在脑子里。
`claim` 说清「这条标识是什么」，`scope` 说清「它在多大范围里稳定」。

铁律：

* 一个 `(channel, claim, external_id)` 同时只能指向一个 uid（主键保证）；
* 同一个渠道里，一个 external_id 值不管挂在哪个 claim 下，活行必须指向同一个人
  （否则「同一串字符既是 open_id 又是用户名」会让人格分裂）—— 冲突宁可报错；
* 一个 uid 可以有多条绑定（同一个人多个飞书标识 / 飞书 + Web）；
* 绑定对象必须是**已存在且 active** 的账号 —— 不允许悬空绑定；
* 解绑 = 置 `revoked_at`，不删行：历史可追溯，重绑回同一个人；
* 解析认不出时**不丢消息**：按匿名来源处理，并记一行 `identity_unresolved`
  供运维补绑定 —— 这张表就是「该给谁补绑定」的待办清单。
"""

from __future__ import annotations

import re
import sqlite3

import unified_model as um

__all__ = [
    "BindingError", "normalize", "normalize_claim",
    "bind", "resolve", "resolve_uid", "resolve_identity",
    "record_unresolved", "list_unresolved",
    "for_uid", "unbind", "list_bindings",
]

_CHANNEL_RE = re.compile(r"^[a-z][a-z0-9_-]{1,31}$")
_CLAIM_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
_EXTERNAL_MAX = 128

_BINDING_SELECT = (
    "SELECT b.channel, b.claim, b.scope, b.external_id, b.uid, b.label,"
    " b.created_at, a.handle, a.display_name, a.kind"
    " FROM account_bindings b JOIN accounts a ON a.uid = b.uid")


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


def normalize_claim(claim: str) -> str:
    """claim 名归一化（小写 + 形状校验）；空串表示「调用方没指定」。"""
    name = str(claim or "").strip().lower()
    if not name:
        return ""
    if not _CLAIM_RE.match(name):
        raise BindingError(f"非法 claim：{claim!r}", code="invalid_claim")
    return name


def _binding_dict(row) -> dict:
    """`_BINDING_SELECT` 的一行 ⇒ 解析结果（带 claim / scope / matched_by）。"""
    return {
        "channel": row["channel"],
        "claim": row["claim"],
        "scope": row["scope"],
        "external_id": row["external_id"],
        "uid": row["uid"],
        "handle": row["handle"],
        "display_name": row["display_name"],
        "kind": row["kind"],
        "label": row["label"],
        "bound_at": row["created_at"],
        "matched_by": "binding",
    }


def bind(conn: sqlite3.Connection, channel: str, external_id: str, uid: str,
         *, claim: str = "", scope: str = "", label: str = "",
         created_by: str = "", allow_move: bool = False) -> dict:
    """把外部身份绑到 uid（幂等）。

    `claim` 不传时按 `external_id` 形状推断（`on_` / `ou_` / 其余用户名），判不出
    就直接拒绝 —— 新写入**不允许产生空 claim 的行**，那种行在线解析永远命中不了。

    `allow_move=False` 时，已绑定到**另一个** uid 的身份会被拒绝 —— 静默改绑
    等于把一个人的历史悄悄挪给别人，必须由调用方显式表达意图。
    """
    ch, ext = normalize(channel, external_id)
    uid = str(uid or "").strip().upper()
    if not uid:
        raise BindingError("uid 不能为空", code="uid_required")

    name = normalize_claim(claim) or um.infer_claim(ext)
    if not name:
        raise BindingError("无法判定 claim，请显式指定（如 open_id / union_id / username）",
                           code="claim_required")
    scope_value = str(scope or "").strip().lower() or um.claim_scope(name)
    if scope_value not in um.CLAIM_SCOPES:
        raise BindingError(
            f"非法 scope：{scope!r}（可选 {'/'.join(um.CLAIM_SCOPES)}）",
            code="invalid_scope")

    account = conn.execute(
        "SELECT uid, handle, display_name, status FROM accounts WHERE uid = ?",
        (uid,)).fetchone()
    if not account:
        raise BindingError(f"账号不存在：{uid}", code="account_not_found", status=404)
    if (account["status"] or "active") != "active":
        raise BindingError(f"账号已停用：{uid}", code="account_inactive", status=409)

    row = conn.execute(
        "SELECT uid, revoked_at FROM account_bindings"
        " WHERE channel = ? AND claim = ? AND external_id = ?",
        (ch, name, ext)).fetchone()
    if row and row["uid"] != uid:
        if row["revoked_at"] is None and not allow_move:
            raise BindingError(
                f"{ch}/{name}:{ext} 已绑定到 {row['uid']}；改绑需显式 allow_move",
                code="already_bound", status=409)

    # 同一串 external_id 在别的 claim 下指向别人 ⇒ 人格分裂，宁可报错也不猜
    conflicts = conn.execute(
        "SELECT claim, uid FROM account_bindings"
        " WHERE channel = ? AND external_id = ? AND claim <> ? AND uid <> ?"
        " AND revoked_at IS NULL", (ch, ext, name, uid)).fetchall()
    if conflicts:
        detail = ", ".join(f"{r['claim']}→{r['uid']}" for r in conflicts)
        raise BindingError(
            f"{ch}:{ext} 在其它 claim 下已属于别人（{detail}）；"
            "请先解绑那条再绑",
            code="claim_conflict", status=409)

    conn.execute(
        "INSERT INTO account_bindings"
        " (channel, claim, scope, external_id, uid, label, created_by, revoked_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, NULL)"
        " ON CONFLICT(channel, claim, external_id) DO UPDATE SET"
        "  uid = excluded.uid, scope = excluded.scope, label = excluded.label,"
        "  created_by = excluded.created_by, revoked_at = NULL,"
        "  updated_at = datetime('now','localtime')",
        (ch, name, scope_value, ext, uid, str(label or "")[:128],
         str(created_by or "")[:64]))
    return {
        "channel": ch, "claim": name, "scope": scope_value,
        "external_id": ext, "uid": uid,
        "handle": account["handle"], "display_name": account["display_name"],
        "created": row is None, "moved": bool(row and row["uid"] != uid),
    }


def resolve(conn: sqlite3.Connection, channel: str, external_id: str,
            claim: str = ""):
    """外部身份 → 账号；未绑定/已解绑 → None（调用方决定拒绝还是建号）。

    `claim` 给了就按 `(channel, claim, external_id)` 精确查；没给就把该 external_id
    在该渠道下的活行都捞出来 —— 只有一行就返回它，多行但都指向同一个人时优先用
    「形状推得出来的那个 claim」。**推断不出就不猜**：多行指向不同 uid 时报
    `ambiguous`，让人带上 claim 再问。
    """
    ch, ext = normalize(channel, external_id)
    name = normalize_claim(claim)

    rows = conn.execute(
        _BINDING_SELECT + " WHERE b.channel = ? AND b.external_id = ?"
        " AND b.revoked_at IS NULL", (ch, ext)).fetchall()
    if name:
        rows = [r for r in rows if r["claim"] == name]
    if not rows:
        return None
    uids = sorted({r["uid"] for r in rows})
    if len(uids) > 1:
        raise BindingError(
            f"{ch}:{ext} 同时指向多个账号（{', '.join(uids)}）；请带 claim 精确查询",
            code="ambiguous", status=409)
    row = rows[0]
    if not name:
        # 没指定 claim：形状能推出来就优先用它那一行，否则这行就是唯一答案
        inferred = um.infer_claim(ext)
        for candidate in rows:
            if candidate["claim"] == inferred:
                row = candidate
                break
    return _binding_dict(row)


def resolve_uid(conn: sqlite3.Connection, channel: str, external_id: str,
                claim: str = ""):
    """只要 uid 的简版（热路径用）。"""
    hit = resolve(conn, channel, external_id, claim)
    return hit["uid"] if hit else None


def _claim_pairs(claims) -> list:
    """把调用方给的 claims 折成 `[(claim, external_id), …]`（保持声明顺序）。

    接受三种形状（都能表达「强 → 弱」的次序）：

        {"union_id": "on_x", "open_id": "ou_x"}          # dict（3.7+ 保序）
        [("union_id", "on_x"), ("open_id", "ou_x")]      # 二元组序列
        [{"claim": "union_id", "external_id": "on_x"}]   # 对象序列
    """
    if not claims:
        return []
    items = claims.items() if isinstance(claims, dict) else iter(claims)
    pairs = []
    for item in items:
        if isinstance(item, dict):
            raw_claim, raw_ext = item.get("claim", ""), item.get("external_id", "")
        else:
            try:
                raw_claim, raw_ext = item
            except (TypeError, ValueError) as exc:
                raise BindingError(
                    f"claims 条目形状不对：{item!r}（要 (claim, external_id) 或 dict）",
                    code="invalid_claims") from exc
        ext = str(raw_ext or "").strip()
        if not ext:
            continue                      # 这个渠道没提供这级标识 —— 跳过，不是错误
        name = normalize_claim(raw_claim)
        if not name:
            raise BindingError(f"claims 条目缺 claim：{item!r}", code="claim_required")
        pairs.append((name, ext))
    return pairs


def resolve_identity(conn: sqlite3.Connection, channel: str, claims,
                     *, record_miss: bool = True):
    """**在线解析的唯一入口**：按 claim 顺序（强 → 弱）查绑定，命中即停。

    成功返回解析结果（`matched_by='binding'`，带命中的 `claim` / `scope`）；
    全都没命中返回 None，并往 `identity_unresolved` 记一行 —— 只记**最强**的那个
    claim（设计 §4.3「记一行」）：它就是运维补绑定的入口，弱标识命中不了不代表
    强标识也该另开一行。

    调用方负责 commit（解析路径通常与入站落库在同一个写事务里）。
    """
    pairs = _claim_pairs(claims)
    if not pairs:
        return None
    for name, ext in pairs:
        hit = resolve(conn, channel, ext, name)
        if hit:
            return hit
    if record_miss:
        record_unresolved(conn, channel, *pairs[0])
    return None


def record_unresolved(conn: sqlite3.Connection, channel: str, claim: str,
                      external_id: str) -> int:
    """记一条「认不出」的入站（同键累加 hits），返回累计次数。"""
    ch, ext = normalize(channel, external_id)
    name = normalize_claim(claim)
    if not name:
        raise BindingError("审计行必须有 claim", code="claim_required")
    conn.execute(
        "INSERT INTO identity_unresolved"
        " (channel, claim, external_id, first_seen, last_seen, hits)"
        " VALUES (?, ?, ?, datetime('now','localtime'),"
        " datetime('now','localtime'), 1)"
        " ON CONFLICT(channel, claim, external_id) DO UPDATE SET"
        "  last_seen = datetime('now','localtime'), hits = hits + 1",
        (ch, name, ext))
    row = conn.execute(
        "SELECT hits FROM identity_unresolved"
        " WHERE channel = ? AND claim = ? AND external_id = ?",
        (ch, name, ext)).fetchone()
    return int(row[0]) if row is not None else 0


def list_unresolved(conn: sqlite3.Connection, limit: int = 100) -> list:
    """待补绑定的入站清单（最近出现的在前）。"""
    rows = conn.execute(
        "SELECT channel, claim, external_id, first_seen, last_seen, hits"
        " FROM identity_unresolved ORDER BY last_seen DESC, channel, claim,"
        " external_id LIMIT ?", (int(limit),)).fetchall()
    return [dict(r) for r in rows]


def for_uid(conn: sqlite3.Connection, uid: str) -> list:
    """这个账号在哪些渠道有身份（解绑的也列，带 revoked_at）。"""
    rows = conn.execute(
        "SELECT channel, claim, scope, external_id, label, created_at, revoked_at"
        " FROM account_bindings WHERE uid = ?"
        " ORDER BY channel, claim, external_id",
        (str(uid or "").strip().upper(),)).fetchall()
    return [dict(r) for r in rows]


def unbind(conn: sqlite3.Connection, channel: str, external_id: str,
           claim: str = "") -> bool:
    """解绑（软删）：历史保留，重绑回同一个人即可续上。返回是否真的解绑了行。

    没给 `claim` 时把该 external_id 在该渠道下的所有活行一并解绑 —— 这正是
    「这个人从渠道里消失了」的语义。
    """
    ch, ext = normalize(channel, external_id)
    name = normalize_claim(claim)
    where = "WHERE channel = ? AND external_id = ? AND revoked_at IS NULL"
    params: tuple = (ch, ext)
    if name:
        where = "WHERE channel = ? AND claim = ? AND external_id = ? AND revoked_at IS NULL"
        params = (ch, name, ext)
    cur = conn.execute(
        "UPDATE account_bindings SET revoked_at = datetime('now','localtime'),"
        " updated_at = datetime('now','localtime') " + where, params)
    return bool(cur.rowcount)


def list_bindings(conn: sqlite3.Connection, *, channel: str = "",
                  claim: str = "", uid: str = "",
                  include_revoked: bool = False) -> list:
    """列绑定（运维面用；默认只列生效中的）。"""
    sql = ("SELECT b.channel, b.claim, b.scope, b.external_id, b.uid, b.label,"
           " b.created_at, b.revoked_at, a.handle, a.display_name"
           " FROM account_bindings b LEFT JOIN accounts a ON a.uid = b.uid")
    where, params = [], []
    if channel:
        where.append("b.channel = ?")
        params.append(str(channel).strip().lower())
    if claim:
        name = normalize_claim(claim)
        where.append("b.claim = ?")
        params.append(name)
    if uid:
        where.append("b.uid = ?")
        params.append(str(uid).strip().upper())
    if not include_revoked:
        where.append("b.revoked_at IS NULL")
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY b.channel, b.claim, b.external_id"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]
