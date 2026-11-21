#!/usr/bin/env python3
"""智能体工具进度（`agent_progress`）—— 只写事件账本，不进消息流

设计真源：`Obsidian/🎨 设计部/牧笛对齐飞书-换行与工具过程可见-设计方案.md` §3.2 / §3.3。

一句话：**「智能体正在调工具」是过程面，走 `im_events`；对话消息是内容面，
一字不改。** 写在这里的三种事实永远不会发生：

1. 不写 `flute_messages` —— 否则进度会变成对话气泡，污染上下文；
2. 不占 `seq` —— 否则每条进度都会推进会话状态机（A2A 轮次 / 回执全被带偏）；
3. 不给 A2A 对端 —— 门禁见下（`human_peer_exists`）。

门禁判据（设计 §3.3 的硬要求）：**该会话里除上报方之外，必须存在
`accounts.kind='human'` 的参与者**，否则 204 且不落库。A2A（agent ↔ agent）
没有观众，进度只对人有意义。

⚠️ 设计原文写「会话对端是 human」，但上报方（agent）的对端恰恰是 agent；
逐字照做会把唯一有观众的场景挡在门外。本模块按**同一意图**落地为
「除上报方之外有真人参与者」（报告人自己是人的情况不算，人不需要看自己的
工具进度），与 `reactions.is_a2a` 的「不是 A2A」口径一致。
"""

from __future__ import annotations

import os
import sqlite3
import time

import im_events
import unified_messages

#: 事件类型（走 `im_events.EVENT_KINDS` 白名单）
KIND = "agent_progress"

#: 允许的状态。三值就够了：开始、成功、失败。
STATES = ("running", "ok", "error")

#: 缺省状态（适配器只报「开始了」时不必重复写 state）
DEFAULT_STATE = "running"

#: 长度上限（防止适配器灌长文本把账本撑爆 / 前端一行放不下）
MAX_TOOL_CHARS = 40
MAX_SUMMARY_CHARS = 200
MAX_TURN_ID_CHARS = 64

#: 保留天数：过程面比消息面短（设计 §3.3 要求 7 天）
RETENTION_DAYS = int(os.environ.get("FLUTE_PROGRESS_RETENTION_DAYS", "7"))


class InvalidProgress(ValueError):
    """上报体不合法（形状 / 状态值）。server 侧翻成 400。"""


def _clip(value, limit: int) -> str:
    """去首尾空白后截断到 `limit` 个字符（按字符，不按字节）。"""
    text = str(value or "").strip()
    return text[:limit]


def normalize(tool, state, summary, turn_id, *, ts: "int | None" = None) -> dict:
    """把上报体归一化成事件 payload：`{tool, state, summary, ts, turn_id}`。

    - `tool` 必填（工具名，≥1 字符）
    - `state` 缺省 `running`；显式给了非法值就拒（不猜）
    - `summary` / `turn_id` 可选
    - 三个字符串字段都按上限截断 —— 截断发生在**落库前**，账本里不留长文
    """
    tool_name = _clip(tool, MAX_TOOL_CHARS)
    if not tool_name:
        raise InvalidProgress("tool 必填（工具名）")
    state_value = _clip(state, 16).lower() or DEFAULT_STATE
    if state_value not in STATES:
        raise InvalidProgress(
            f"state 必须是 {' / '.join(STATES)} 之一，收到 {state_value!r}")
    return {
        "tool": tool_name,
        "state": state_value,
        "summary": _clip(summary, MAX_SUMMARY_CHARS),
        "ts": int(ts if ts is not None else time.time()),
        "turn_id": _clip(turn_id, MAX_TURN_ID_CHARS),
    }


def human_peer_exists(conn: sqlite3.Connection, conversation_row, reporter_uid: str) -> bool:
    """除上报方之外，会话里还有真人参与者吗？

    复用现有账号查询（`unified_messages.participants` + `find_account`），
    不另造身份判定。查不到账号（v5.0 之前的存量智能体）⇒ 不是人。
    """
    reporter_uid = (reporter_uid or "").strip()
    for uid in unified_messages.participants(conversation_row):
        if (uid or "").strip() == reporter_uid:
            continue
        account = unified_messages.find_account(conn, uid)
        if account is None:
            continue
        if (account["kind"] or "").strip().lower() == "human":
            return True
    return False


def record(conn: sqlite3.Connection, conversation_row, reporter_uid: str,
           payload: dict) -> int:
    """门禁 + 落库。返回 `im_events.id`；**0 表示被 A2A 门禁拦下（未落库）**。

    调用方（server）必须已在 `conn` 上验过「上报方是该会话参与者」。
    """
    if not human_peer_exists(conn, conversation_row, reporter_uid):
        return 0
    conversation_id = conversation_row["conversation_id"]
    return im_events.append_event(conversation_id, KIND, payload)


__all__ = [
    "KIND", "STATES", "DEFAULT_STATE", "MAX_TOOL_CHARS", "MAX_SUMMARY_CHARS",
    "MAX_TURN_ID_CHARS", "RETENTION_DAYS", "InvalidProgress",
    "normalize", "human_peer_exists", "record",
]
