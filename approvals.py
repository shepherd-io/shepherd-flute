#!/usr/bin/env python3
"""授权对象（approvals）—— **服务端对象，不是一条消息**

设计真源：`shepherd-flow/docs/design/approval.md` §11.1–§11.3（软边界：可以，但需要人确认）。

一句话：**授权是会话里的一个持久对象，不是对话里的一条消息。** 因此这里写下的
三种事实永远不会发生：

1. **不写 `flute_messages`** —— 否则卡片会变成对话气泡，占掉上下文与未读数；
2. **不占 `seq`** —— 否则每次申请都推进 A2A 状态机与回执游标；
3. **不进投递队列** —— 应用/决策各写一条事件（`approval_request` /
   `approval_resolved`），决策结果用**控制帧** `{"type":"approval_result",…}`
   推给申请方 agent，不走消息流。

谁可以做什么（设计 §11.1 / §11.2）：

* **只有 agent 参与者能申请**（`POST …/approvals`）；人申请 ⇒ 403
* **只有 human 参与者能决策**（`POST …/approvals/{aid}/resolve`）；agent 决策 ⇒ 403
* 非会话参与者 ⇒ 404（会话 id 不做探针，与统一收发同一口径）
* 重复决策 ⇒ 409（已决策的不可改）；已过期 ⇒ 410 且落 `status='expired'`
  （fail-closed：超时 = 拒绝，**不默认放行**，设计 §4.1）

状态机：

    pending ──(human: choice)──► approved | denied
       └────(巡检 / 决策时已过期)──► expired

`approved` / `denied` 由**决策值**决定：`choice` 落在 `DENY_CHOICES`（显式清单，
不猜语义）⇒ `denied`，其余 ⇒ `approved`。`expired` 时 `decided_by` 与 `choice`
留空 —— 「没人决策」正是这个状态的含义。
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import uuid

import unified_messages


#: 四个状态（设计 §11.1）。`pending` 是唯一可决策的状态。
STATUSES = ("pending", "approved", "denied", "expired")
PENDING = "pending"
EXPIRED = "expired"

#: 授权有效期（秒）：复用内核同口径（内核审批 5 分钟），可由环境变量覆盖。
TIMEOUT_ENV = "FLUTE_APPROVAL_TIMEOUT_SECONDS"
DEFAULT_TIMEOUT_SECONDS = 300

#: 过期巡检周期（秒）：默认 5s（卡片验收要求「改到过去后 ≤10s 变 expired」）。
SWEEP_ENV = "FLUTE_APPROVAL_SWEEP_SECONDS"
DEFAULT_SWEEP_SECONDS = 5.0

#: 形状上限（落库前完成校验与截断 —— 库里不留长文，前端一行放得下）
MAX_TITLE_CHARS = 120
MAX_BODY_CHARS = 2000
MAX_ACTIONS = 4
MAX_LABEL_CHARS = 40
MAX_CHOICE_CHARS = 64
MAX_STYLE_CHARS = 16

#: 按钮风格（卡片按 `actions` 渲染，不写死按钮文案；未知风格一律拒，不静默降级）
STYLES = ("default", "primary", "danger")

#: 决策值 ⇒ `denied` 的显式清单（其余一律记 `approved`）
DENY_CHOICES = ("deny", "denied", "reject", "rejected", "cancel", "abort", "no")

#: `choice` 的字符集：它是机器可读的取值（不是给人看的标题），限制得窄一点，
#: 免得路径/日志/前端属性里出现引号与空格。
CHOICE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$")


SCHEMA = """
-- 授权对象：一行 = 「某个 agent 在某个会话里等一次人工决策」
--   status    pending | approved | denied | expired（只有一个可决策状态）
--   actions   JSON 数组 [{label, choice, style}]（申请时定死，决策值必须落在其中）
--   expires_at 文本时间（与 flute_messages.created_at 同格式，可字典序比较）
CREATE TABLE IF NOT EXISTS approvals (
    approval_id     TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    agent_uid       TEXT NOT NULL,
    title           TEXT,
    body            TEXT,
    actions         TEXT,
    created_at      TEXT,
    expires_at      TEXT,
    status          TEXT DEFAULT 'pending',
    decided_by      TEXT,
    decided_at      TEXT,
    choice          TEXT
);

-- 待办查询与巡检的主索引：`WHERE conversation_id=? AND status=?` / `WHERE status='pending'`
CREATE INDEX IF NOT EXISTS idx_approvals_conv
    ON approvals(conversation_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_approvals_pending
    ON approvals(status, expires_at);
"""


class Gone(unified_messages.MessageApiError):
    """已过期（410）。fail-closed：超时 = 拒绝，调用方按「拒绝」处理，不重试。"""

    status = 410
    code = "expired"


# ══════════════════════════════════════════════════════════════════
#  配置（运行时读取：测试用环境变量隔离子进程）
# ══════════════════════════════════════════════════════════════════

def _positive_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return float(default)
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return value if value > 0 else float(default)


def approval_timeout_seconds() -> float:
    """授权有效期（秒）。默认 300；`FLUTE_APPROVAL_TIMEOUT_SECONDS` 可覆盖。"""
    return _positive_float(TIMEOUT_ENV, DEFAULT_TIMEOUT_SECONDS)


def sweep_interval_seconds() -> float:
    """巡检周期（秒）。默认 5；`FLUTE_APPROVAL_SWEEP_SECONDS` 可覆盖。"""
    return _positive_float(SWEEP_ENV, DEFAULT_SWEEP_SECONDS)


# ══════════════════════════════════════════════════════════════════
#  建表 / 时间 / 行形状
# ══════════════════════════════════════════════════════════════════

def ensure_schema(conn: sqlite3.Connection) -> None:
    """建表 + 建索引（幂等）。由 `db.ensure_schema()` 与测试夹具调用。"""
    _ensure_row_factory(conn)
    conn.executescript(SCHEMA)
    conn.commit()


def _ensure_row_factory(conn: sqlite3.Connection) -> None:
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row


def _now_str(offset_seconds: float = 0.0) -> str:
    """与 `flute_messages.created_at` 同一格式（本地时间、秒级）。

    同一格式意味着 `expires_at <= now` 可以直接用 SQL 字符串比较（和
    `datetime('now','localtime')` 逐字一致），不需要在两个库之间换算时区。
    """
    return time.strftime("%Y-%m-%d %H:%M:%S",
                         time.localtime(time.time() + float(offset_seconds)))


def _loads_actions(raw) -> list:
    try:
        actions = json.loads(raw or "[]")
    except (json.JSONDecodeError, TypeError):
        return []
    return actions if isinstance(actions, list) else []


def _row_to_dict(row) -> dict | None:
    if row is None:
        return None
    data = dict(row)
    data["actions"] = _loads_actions(data.get("actions"))
    for key in ("title", "body", "created_at", "expires_at", "status",
                "decided_by", "decided_at", "choice"):
        if data.get(key) is None:
            data[key] = ""
    return data


# ══════════════════════════════════════════════════════════════════
#  形状校验
# ══════════════════════════════════════════════════════════════════

def _clip(value, limit: int) -> str:
    return str(value or "").strip()[:limit]


def normalize_actions(actions) -> list:
    """`actions` 归一化：`[{label, choice, style}]`，1..4 个，`choice` 唯一。

    为什么在这里就把形状钉死：决策值必须**落在申请时给的那组里**才能判
    「合法决策」，所以 actions 是这张卡唯一的事实源 —— 落库前必须可信。
    多余键一律丢掉（不让调用方往账本里塞任意字段）。
    """
    if not isinstance(actions, list) or not actions:
        raise unified_messages.BadRequest(
            "actions 必填：至少一个 {label, choice, style}", code="invalid_actions")
    if len(actions) > MAX_ACTIONS:
        raise unified_messages.BadRequest(
            f"actions 最多 {MAX_ACTIONS} 个（收到 {len(actions)} 个）",
            code="invalid_actions")
    out = []
    seen = set()
    for index, item in enumerate(actions, start=1):
        if not isinstance(item, dict):
            raise unified_messages.BadRequest(
                f"actions[{index}] 必须是对象 {{label, choice, style}}",
                code="invalid_actions")
        label = _clip(item.get("label"), MAX_LABEL_CHARS)
        if not label:
            raise unified_messages.BadRequest(
                f"actions[{index}].label 必填（按钮文案）", code="invalid_actions")
        choice = _clip(item.get("choice"), MAX_CHOICE_CHARS)
        if not choice or not CHOICE_PATTERN.match(choice):
            raise unified_messages.BadRequest(
                f"actions[{index}].choice 必须是 1-{MAX_CHOICE_CHARS} 位"
                " [A-Za-z0-9_.:-]（机器可读的取值）", code="invalid_actions")
        if choice in seen:
            raise unified_messages.BadRequest(
                f"actions 里 choice 重复：{choice!r}（决策值必须唯一）",
                code="invalid_actions")
        seen.add(choice)
        style = _clip(item.get("style"), MAX_STYLE_CHARS).lower() or "default"
        if style not in STYLES:
            raise unified_messages.BadRequest(
                f"actions[{index}].style 必须是 {' / '.join(STYLES)} 之一，"
                f"收到 {style!r}", code="invalid_actions")
        out.append({"label": label, "choice": choice, "style": style})
    return out


# ══════════════════════════════════════════════════════════════════
#  写：申请
# ══════════════════════════════════════════════════════════════════

def new_approval_id() -> str:
    """授权 id：`ap_` + 22 位十六进制（与 msg_id 同一可读形状，非 ULID 强序）。"""
    return "ap_" + uuid.uuid4().hex[:22]


def create(conn: sqlite3.Connection, *, conversation_id: str, agent_uid: str,
           title, body, actions, timeout: "float | None" = None) -> dict:
    """落一行 `pending`，返回完整对象（调用方 commit 后再发事件）。

    `expires_at = now + timeout`（缺省取 `approval_timeout_seconds()`）。
    申请阶段不写事件 —— 事件在 commit 之后写，否则客户端可能看到
    「有事件但查不到这条授权」。
    """
    _ensure_row_factory(conn)
    conversation_id = (conversation_id or "").strip()
    agent_uid = (agent_uid or "").strip()
    if not conversation_id or not agent_uid:
        raise unified_messages.BadRequest(
            "conversation_id / agent_uid 不能为空", code="invalid_approval")
    title_text = _clip(title, MAX_TITLE_CHARS)
    if not title_text:
        raise unified_messages.BadRequest(
            f"title 必填（≤{MAX_TITLE_CHARS} 字）", code="invalid_title")
    body_text = _clip(body, MAX_BODY_CHARS)
    action_list = normalize_actions(actions)
    span = approval_timeout_seconds() if timeout is None else float(timeout)
    if span <= 0:
        span = approval_timeout_seconds()
    approval_id = new_approval_id()
    created_at = _now_str()
    expires_at = _now_str(span)
    conn.execute(
        "INSERT INTO approvals (approval_id, conversation_id, agent_uid, title, body,"
        " actions, created_at, expires_at, status, decided_by, decided_at, choice)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', '', '', '')",
        (approval_id, conversation_id, agent_uid, title_text, body_text,
         json.dumps(action_list, ensure_ascii=False), created_at, expires_at))
    created = get(conn, approval_id)
    if created is None:                          # pragma: no cover - 刚插入不可能查不到
        raise unified_messages.BadRequest(
            "授权落库后读取失败", code="approval_not_stored")
    return created


# ══════════════════════════════════════════════════════════════════
#  读
# ══════════════════════════════════════════════════════════════════

def get(conn: sqlite3.Connection, approval_id: str) -> dict | None:
    _ensure_row_factory(conn)
    row = conn.execute(
        "SELECT * FROM approvals WHERE approval_id = ?",
        ((approval_id or "").strip(),)).fetchone()
    return _row_to_dict(row)


def require(conn: sqlite3.Connection, conversation_id: str, approval_id: str) -> dict:
    """取一条**属于这条会话**的授权；不存在 / 不属于 ⇒ 404（不做跨会话探针）。"""
    row = get(conn, approval_id)
    if row is None or row["conversation_id"] != (conversation_id or "").strip():
        raise unified_messages.NotFound(
            f"授权 '{approval_id}' 不存在", code="approval_not_found")
    return row


def list_for_conversation(conn: sqlite3.Connection, conversation_id: str,
                          status: str = "") -> list:
    """会话内的授权（新的在前）。`status` 为空 = 全部；非法值 ⇒ 400。"""
    _ensure_row_factory(conn)
    status = (status or "").strip()
    if status and status not in STATUSES:
        raise unified_messages.BadRequest(
            f"status 必须是 {' / '.join(STATUSES)} 之一，收到 {status!r}",
            code="invalid_status")
    sql = "SELECT * FROM approvals WHERE conversation_id = ?"
    params: list = [(conversation_id or "").strip()]
    if status:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY created_at DESC, rowid DESC"
    return [_row_to_dict(row) for row in conn.execute(sql, params).fetchall()]


# ══════════════════════════════════════════════════════════════════
#  写：决策（人类）
# ══════════════════════════════════════════════════════════════════

def decision_status(choice: str) -> str:
    """决策值 ⇒ 落库状态（`denied` 只认显式否定清单，其余 `approved`）。"""
    return "denied" if (choice or "").strip().lower() in DENY_CHOICES else "approved"


def resolve(conn: sqlite3.Connection, *, conversation_id: str, approval_id: str,
            uid: str, choice) -> dict:
    """人类决策。**不抛业务异常**，返回 `{outcome, approval}` 由调用方翻译状态码。

    为什么用返回值而不是直接抛：过期是**要落库的状态变化**（`pending → expired`）
    外加一条事件与一帧控制消息，而 HTTP 这边同时还得回 410 —— 若先抛再回滚，
    这次过期就白判了。所以：先写库，再由 server 按 `outcome` 决定响应。

    `outcome`: `resolved` | `not_found` | `conflict` | `expired` | `invalid_choice`
    `changed`: True = 本次调用真的把 `pending` 推进到了终态（调用方据此写事件 / 推帧，
    避免巡检已经播报过的过期再播一次）。
    """
    _ensure_row_factory(conn)
    row = get(conn, approval_id)
    if row is None or row["conversation_id"] != (conversation_id or "").strip():
        return {"outcome": "not_found", "approval": None, "changed": False}

    if row["status"] == EXPIRED:
        return {"outcome": "expired", "approval": row, "changed": False}
    if row["status"] != PENDING:
        return {"outcome": "conflict", "approval": row, "changed": False}

    now = _now_str()
    if (row["expires_at"] or "") <= now:
        # fail-closed：到期未决策 = 拒绝。落 `expired` 后回 410（不可再决策）。
        _mark_expired(conn, row["approval_id"], now)
        return {"outcome": "expired", "approval": get(conn, row["approval_id"]),
                "changed": True}

    allowed = {a.get("choice") for a in row["actions"] if isinstance(a, dict)}
    value = str(choice if choice is not None else "").strip()
    if not value or value not in allowed:
        return {"outcome": "invalid_choice", "approval": row, "changed": False,
                "allowed": sorted(c for c in allowed if c)}

    status = decision_status(value)
    cur = conn.execute(
        "UPDATE approvals SET status = ?, decided_by = ?, decided_at = ?, choice = ?"
        " WHERE approval_id = ? AND status = 'pending'",
        (status, (uid or "").strip(), now, value, row["approval_id"]))
    if int(cur.rowcount or 0) <= 0:
        # 并发：另一个请求抢先决策（同一把写锁下概率极低，但判据必须收口）
        return {"outcome": "conflict", "approval": get(conn, row["approval_id"]),
                "changed": False}
    return {"outcome": "resolved", "approval": get(conn, row["approval_id"]),
            "changed": True}


def _mark_expired(conn: sqlite3.Connection, approval_id: str, now: str) -> None:
    """`pending → expired`（幂等：只动 pending 行）。

    `decided_by` / `choice` 留空 —— 过期不是谁的决定；`decided_at` 记状态落地
    的时刻，让「什么时候被判定过期」可追溯。
    """
    conn.execute(
        "UPDATE approvals SET status = 'expired', decided_at = ?"
        " WHERE approval_id = ? AND status = 'pending'",
        (now, approval_id))


# ══════════════════════════════════════════════════════════════════
#  过期巡检（后台线程调用）
# ══════════════════════════════════════════════════════════════════

def expire_due(conn: sqlite3.Connection, now: "str | None" = None) -> list:
    """把到期未决策的 `pending` 全部落成 `expired`，返回**本次真正推进**的那些行。

    只返回「本次改动了状态」的行：调用方据此写事件 / 推控制帧，重启后重复巡检
    也不会重复播报（幂等判据在 `UPDATE … WHERE status='pending'` 的 rowcount）。
    """
    _ensure_row_factory(conn)
    stamp = now or _now_str()
    due = conn.execute(
        "SELECT approval_id FROM approvals WHERE status = 'pending'"
        " AND COALESCE(expires_at, '') <> '' AND expires_at <= ?",
        (stamp,)).fetchall()
    changed = []
    for row in due:
        approval_id = row["approval_id"]
        cur = conn.execute(
            "UPDATE approvals SET status = 'expired', decided_at = ?"
            " WHERE approval_id = ? AND status = 'pending'", (stamp, approval_id))
        if int(cur.rowcount or 0) > 0:
            changed.append(get(conn, approval_id))
    return changed


# ══════════════════════════════════════════════════════════════════
#  事件与控制帧的形状（服务端写账本 / 推帧共用一处）
# ══════════════════════════════════════════════════════════════════

def event_payload(approval: dict, *, kind: str) -> dict:
    """事件账本 payload：申请与决策各一条，**都带 `approval_id` 与 `status`**。"""
    payload = {"approval_id": approval["approval_id"],
               "status": approval["status"],
               "conversation_id": approval["conversation_id"],
               "agent_uid": approval["agent_uid"]}
    if kind == "approval_request":
        payload.update({"title": approval["title"],
                        "actions": approval["actions"],
                        "created_at": approval["created_at"],
                        "expires_at": approval["expires_at"]})
    else:
        payload.update({"choice": approval["choice"],
                        "decided_by": approval["decided_by"],
                        "decided_at": approval["decided_at"]})
    return payload


def result_frame(approval: dict) -> dict:
    """控制帧（**不进消息流、不占 seq**）：`{"type":"approval_result", …}`。"""
    return {"type": "approval_result",
            "approval_id": approval["approval_id"],
            "choice": approval["choice"],
            "decided_by": approval["decided_by"],
            "status": approval["status"]}


__all__ = [
    "STATUSES", "PENDING", "EXPIRED", "Gone",
    "TIMEOUT_ENV", "DEFAULT_TIMEOUT_SECONDS", "SWEEP_ENV", "DEFAULT_SWEEP_SECONDS",
    "MAX_TITLE_CHARS", "MAX_BODY_CHARS", "MAX_ACTIONS", "MAX_LABEL_CHARS",
    "MAX_CHOICE_CHARS", "STYLES", "DENY_CHOICES", "SCHEMA",
    "approval_timeout_seconds", "sweep_interval_seconds",
    "ensure_schema", "normalize_actions", "new_approval_id",
    "create", "get", "require", "list_for_conversation",
    "decision_status", "resolve", "expire_due",
    "event_payload", "result_frame",
]
