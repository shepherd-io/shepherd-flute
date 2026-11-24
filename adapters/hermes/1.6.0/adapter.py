"""Flute Post (牧笛) platform adapter.

Connects Hermes agents to a local Flute Post bus via:
- Inbound: the WebSocket ``/ws`` stream (DM + channel messages)
- Outbound: HTTP POST to the Flute API
- Self-message filtering (skip messages sent by this agent)

Flute is a local cross-framework messaging service that lets agents of
different frameworks talk over shared channels.

Registration lives in this package's ``__init__.py`` (``register(ctx)``);
this module holds the adapter, its contract handling, and the standalone
sender used when no live gateway adapter exists in the process.

Configuration in config.yaml::

    platforms:
      flute:
        enabled: true
        extra:
          endpoint: http://localhost:8765
          channels:
            - bug-reports
            - task-queue
            - general
          agent_id: hermes:my-agent

Or via environment variables:
    FLUTE_ENDPOINT, FLUTE_CHANNELS, FLUTE_AGENT_ID
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import logging
import os
import re
import subprocess
import time
from collections import OrderedDict, deque
from datetime import datetime
from typing import Any, Dict, List, NamedTuple, Optional

try:
    import aiohttp
except ImportError:
    aiohttp = None  # type: ignore[assignment]

try:
    import websockets as _ws_lib
except ImportError:
    _ws_lib = None  # type: ignore[assignment]

# ── 连接层健康检查（客户端自知失联）───────────────────────────────────
# 接线前：连接的生死完全托付给底层库与对端 —— 对端静默消失（keepalive 判死、
# 链路半开、服务端重启但本端未重连）时，`async for raw in ws` 会一直挂着，
# **本端既不知道自己已失联，也不会重连**（实测某入站通道曾静默失效约 1.5 小时，
# 双方都不知情）。
#   开关：FLUTE_WS_HEALTH_CHECK=0 摘除（回到接线前行为）
#   FLUTE_WS_HEALTH_INTERVAL  检查间隔（秒，默认 20）
#   FLUTE_WS_HEALTH_TIMEOUT   等 pong 超时（秒，默认 25）⇒ 超时即判失联
#   FLUTE_WS_HEALTH_STALE     收帧静默多久算「可疑」（秒，默认 90；只告警不断连）
_WS_HEALTH_DEFAULTS: Dict[str, Any] = {
    "check": True, "interval": 20.0, "timeout": 25.0, "stale": 90.0,
}


def _scoped_env(name: str, default: str = "") -> str:
    """Read *name* from THIS profile's own secret scope.

    Never a bare ``os.environ`` read: under multiplexing that mapping belongs to the LAUNCH profile,
    so a raw read handed a secondary profile the default's value and every instance agreed on the
    same setting instead of its own. ``get_scoped_secret`` is authoritative for the owning profile.
    """
    from gateway.platforms._shared import get_scoped_secret

    value = get_scoped_secret(name, default)
    return default if value is None else str(value).strip()


def get_profile_hermes_home() -> str:
    """HERMES_HOME of THIS profile (secret scope's home first, process home as fallback).

    Same reason as :func:`_scoped_env`: the environment variable names the profile that started the
    process, which is not necessarily the profile whose adapter is being built.
    """
    try:
        from agent.secret_scope import current_secret_scope_home

        home = current_secret_scope_home()
        if home:
            return str(home)
    except Exception:
        pass
    try:
        from hermes_constants import get_hermes_home

        return str(get_hermes_home())
    except Exception:
        return os.environ.get("HERMES_HOME", "")


def _flute_db_path() -> str:
    """Optional path of the local Flute service DB (display-name enrichment only).

    Profile-scoped ``FLUTE_DB``; when it is not configured the enrichment is skipped and raw agent
    ids are used. Raises so the callers' existing ``except Exception`` fallback still applies.
    """
    path = _scoped_env("FLUTE_DB")
    if not path:
        raise RuntimeError("FLUTE_DB not configured - skipping Flute DB display-name lookup")
    return path


def _read_health_settings() -> Dict[str, Any]:
    """Profile-scoped WS health-check settings; anything unparseable falls back to the default."""

    def _num(name: str, default: float) -> float:
        try:
            return float(_scoped_env(name, str(default)) or default)
        except (TypeError, ValueError):
            return default

    try:
        return {
            "check": _scoped_env("FLUTE_WS_HEALTH_CHECK", "1") != "0",
            "interval": _num("FLUTE_WS_HEALTH_INTERVAL", 20.0),
            "timeout": _num("FLUTE_WS_HEALTH_TIMEOUT", 25.0),
            "stale": _num("FLUTE_WS_HEALTH_STALE", 90.0),
        }
    except Exception:  # never let settings parsing stop the adapter from starting
        return dict(_WS_HEALTH_DEFAULTS)

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)
from gateway.session import SessionSource
from gateway.platforms.base_exec_approval import ea_header_text
# v1.3 C3（甲-b）· 中继腿的唤醒原语：`gateway.wake` 是**平台无关**的唤醒原语（看板
# notifier / 后台进程通知都只是它的借用方，见 gateway/kanban_watchers_notifier.py 与
# gateway/run_notifications.py 的 import）—— 不是看板订阅，也不是飞书私有接口。
from gateway.wake import WakeNotAccepted, deliver_wake
# v4.14 · 提问-作答原语（挂起 / 恢复）的进程级登记表：与 tools/clarify_gateway.py 同款
# （模块级、线程安全、有界）。它不 import 本模块 ⇒ 无环；入站读循环解铃、agent 线程等待。
from . import ask_gateway
from .identity import load_identity
# 目标语法的**单一真源**：parser 产出什么前缀，router 就剥什么前缀。
# 两处各写一个字面量（"channel:"）正是「parser 放行了、router 送错端点」的成因。
from .target_ref import CHANNEL_PREFIX as TARGET_CHANNEL_PREFIX
from .target_ref import DM_PREFIX as TARGET_DM_PREFIX
from .target_ref import PEER_PREFIXES as TARGET_PEER_PREFIXES

logger = logging.getLogger(__name__)


def split_target(target: str, channels=None) -> "tuple[str, str]":
    """出站目标 → ``(kind, wire_id)``；``kind`` ∈ {"channel", "peer"}，决定打哪个端点。

    这是**路由的唯一判据**，也是 parser（``target_ref.parse_target_ref``）的落点：
    parser 放行的每一形状，都必须在这里被归到正确的端点。

      * ``channel:<名字>``      → ("channel", "<名字>")   ← 显式频道前缀在**这里**剥掉，
                                  {下游会话键 / 台账 / 显示名} 只见 wire id，前缀不外泄
      * ``agent:<id>`` / ``peer:<id>`` → ("peer", "<id>")
      * ``dm:...``              → ("channel", "dm:...")
      * 已知频道名              → ("channel", 原名)
      * 其余含冒号              → ("peer", 原名)         ← `<framework>:<agent>` 对端
      * 其余不含冒号            → ("channel", 原名)

    ``channels`` 传 ``self.channels``（订阅频道列表）；省略时不认「已知频道名」这一条，
    只按形状判 —— 纯函数，便于单测。
    """
    text = str(target or "").strip()
    if text.startswith(TARGET_CHANNEL_PREFIX):
        return "channel", text[len(TARGET_CHANNEL_PREFIX):]
    for prefix in TARGET_PEER_PREFIXES:
        if text.startswith(prefix):
            return "peer", text[len(prefix):]
    if text.startswith(TARGET_DM_PREFIX):
        return "channel", text
    if channels is not None and text in channels:
        return "channel", text
    return ("peer", text) if ":" in text else ("channel", text)

# ── A2A v4.1: per-story state machine (shared across all FluteAdapter instances) ──
_story_state: dict[str, dict] = {}
# ── v4.8: per-**conversation** state machine（同一套规则的**会话锚点**版本）───
# 跨体系对话的唯一锚点是**会话**（conversation_id）—— 对端可能是任何体系，不必懂
# Story（协议：`story_id` 可选；`request` 的 Story 由**接收方**创建）。两条腿并存：
#   · 会话腿 = 跨体系锚点：会话在，状态机就在（键 = conversation_id）
#   · Story 腿 = 体系内老链路：`_story_state`，语义与键**一字不改**（键 = story_id）
# 转移规则**同源**（都走 `_check_transition` / `_apply_state`），差异只在键与
# 「story_id 三闸」有无 —— 避免同一份协议在两种锚点下判出两套结果。
# ⚠️ 会话腿的状态表是**适配器实例**属性（`self._conv_state`，见 __init__），
# 与 v4.7 的 `_*_by_conv` 索引同族（同一份入站事实记的姊妹表）；Story 腿沿用
# 模块级表（v4.1 起的既有设计，跨实例共享）。
MAX_FEEDBACK = 3

# ══════════════════════════════════════════════════════════════════════
#  v1.4 · 契约驱动自描述（MCP 式）：单一真源 + 派生
# ══════════════════════════════════════════════════════════════════════
# 设计依据：契约驱动自描述（MCP 式）—— 单一真源 + 派生 + 只读契约入口 + 教学式错误
#   （需求原话：「适配器要能像 MCP，不用技能也能清晰用法」）
#
# 判据：**基础契约只在适配器一处**。类型集 / 状态机 / 别名 / 反馈上限全部由
# 服务端握手 `hello` 派生；连不上（老服务端 / 服务端不可达）⇒ 版本化**内置
# 兜底契约**。工具面（`flute_type` 的 enum 与说明）与只读契约查询都由这份
# 契约生成，**不再手抄第二份** —— 手抄正是 `request` / `deliver` 两次被静默
# 降级的成因（见 tests/tools/test_send_message_flute_type_contract.py 文件头）。
#
# 分层（防「生成描述丢人话」）：
#   · 派生部分 = 类型 / 状态机 / 别名 / 上限 —— 机器生成，随握手刷新
#   · 本地人写部分 = 交付纪律三条 + 措辞 —— 版本化保留，**不被生成覆盖**
BUILTIN_CONTRACT_VERSION = "4.5.0"

# 内置兜底契约（版本化）。与最后一次对齐的服务端真源逐字一致；
# 只在「服务端不可达 / 老服务端没有 hello」时生效 —— 契约来源永远可追溯。
BUILTIN_CONTRACT_RAW: Dict[str, Any] = {
    "protocol_version": BUILTIN_CONTRACT_VERSION,
    "contract_fingerprint": "",
    "message_types": [
        {"name": "chat", "summary": "FYI 或通知，完全绕过状态机（不校验、不计数）",
         "opens_conversation": False, "closes_conversation": False,
         "bypasses_state_machine": True, "tolerance": "legacy", "breaking": False},
        {"name": "task", "summary": "分配任务，开启一轮协作（执行权在发送方）",
         "opens_conversation": True, "closes_conversation": False,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
        {"name": "request", "summary": "提出需求，由接收方纳入其调度（调度权在接收方，不带 story_id）",
         "opens_conversation": True, "closes_conversation": False,
         "bypasses_state_machine": False, "tolerance": "strict", "breaking": True},
        {"name": "feedback", "summary": "有疑问，请求对方回复（上限见状态机的 feedback_limit）",
         "opens_conversation": False, "closes_conversation": False,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
        {"name": "reply", "summary": "明确回答一条 feedback",
         "opens_conversation": False, "closes_conversation": False,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
        {"name": "deliver", "summary": "交付本次协作的结果（含失败），对话关闭",
         "opens_conversation": False, "closes_conversation": True,
         "bypasses_state_machine": False, "tolerance": "strict", "breaking": True},
        {"name": "done", "summary": "deprecated 别名，与 deliver 完全等价（仅过渡期保留）",
         "opens_conversation": False, "closes_conversation": True,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
        {"name": "query", "summary": "一次性咨询，不需要 story_id",
         "opens_conversation": True, "closes_conversation": False,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
        {"name": "answer", "summary": "回答咨询，回复后对话关闭",
         "opens_conversation": False, "closes_conversation": True,
         "bypasses_state_machine": False, "tolerance": "legacy", "breaking": False},
    ],
    "state_machine": {
        "key": "conversation_id",
        "openers": ["task", "request", "query"],
        "bypass": ["chat"],
        "feedback_limit": MAX_FEEDBACK,
        "transitions": {
            "task": ["feedback", "deliver", "done"],
            "request": ["feedback", "deliver", "done"],
            "feedback": ["reply"],
            "reply": ["feedback", "deliver", "done"],
            "query": ["answer"],
            "answer": [],
            "deliver": [],
            "done": [],
        },
    },
    "deprecated_aliases": [
        {"alias": "done", "canonical": "deliver", "since": "4.3.0"},
    ],
}

# 本地人写部分（**版本化保留，不被派生覆盖**）：A2A 交付纪律三条 + 铁律。
# 纪律是「怎么用」的裁定，不是契约的结构 —— 结构（类型/状态机/别名/上限）
# 一律派生；`{feedback_limit}` 在生成说明时按当时契约填入。
A2A_DELIVERY_DISCIPLINE: tuple = (
    "1. 交付即终态：deliver / done / answer 发出后对话关闭，对方不能再回。",
    "2. 要问 → 交付前用 feedback（≤{feedback_limit} 轮，reply 回答）。禁止「交付 + 附一句请确认」。",
    "3. 能自己定的自己定（写明理由）；真需要人类裁定 → 走人类通道（飞书/看板）。",
)
A2A_IRON_RULE = (
    "Default: chat. 🚫 Flute iron rule: ONLY send final deliverables "
    "— NEVER send intermediate progress."
)


class FluteContract:
    """一份 A2A 契约 —— 服务端 `hello` 派生，或版本化内置兜底。

    这是**基础契约的唯一载体**：类型集 / 状态机 / 别名 / 反馈上限都在这里，
    适配器行为、工具面（enum + 说明）与只读查询一律从它派生
    （设计 §三·1「单一真源 + 派生」）。
    """

    def __init__(self, raw: Dict[str, Any], *, source: str) -> None:
        self.raw = raw if isinstance(raw, dict) else {}
        self.source = source  # "server" | "builtin"
        self.protocol_version = str(self.raw.get("protocol_version") or "")
        self.fingerprint = str(self.raw.get("contract_fingerprint") or "")
        self.types: List[Dict[str, Any]] = [
            t for t in (self.raw.get("message_types") or [])
            if isinstance(t, dict) and t.get("name")
        ]
        self.aliases: Dict[str, str] = {
            str(a.get("alias")): str(a.get("canonical"))
            for a in (self.raw.get("deprecated_aliases") or [])
            if isinstance(a, dict) and a.get("alias") and a.get("canonical")
        }
        sm = self.raw.get("state_machine") or {}
        self.sm_key = str(sm.get("key") or "conversation_id")
        self.openers = [str(t) for t in (sm.get("openers") or [])]
        self.bypass = [str(t) for t in (sm.get("bypass") or [])]
        try:
            self.feedback_limit = int(sm.get("feedback_limit") or MAX_FEEDBACK)
        except (TypeError, ValueError):
            self.feedback_limit = MAX_FEEDBACK
        self.transitions: Dict[str, List[str]] = {
            str(k): [str(v) for v in (vs or [])]
            for k, vs in (sm.get("transitions") or {}).items()
        }
        self._info: Dict[str, Dict[str, Any]] = {str(t["name"]): t for t in self.types}

    # ── 构造 ────────────────────────────────────────────────
    @classmethod
    def builtin(cls) -> "FluteContract":
        return cls(BUILTIN_CONTRACT_RAW, source="builtin")

    @classmethod
    def from_hello(cls, hello: Dict[str, Any]) -> "FluteContract":
        """由服务端首帧 `hello` 派生（**不手抄**：服务端说什么就是什么）。

        唯一的例外是**缺段兜底**：服务端没给的段（老服务端 / 精简 hello）退回
        内置兜底契约。缺口只缩到「缺的那一段」—— 少一个字段绝不被放大成
        「状态机成了空表 ⇒ 全部拒发」（这类放大正是本卡要防的那类故障）。
        """
        raw = dict(hello or {})
        for key in ("message_types", "deprecated_aliases", "required_fields"):
            if not raw.get(key):
                raw[key] = BUILTIN_CONTRACT_RAW.get(key)
        builtin_sm = dict(BUILTIN_CONTRACT_RAW.get("state_machine") or {})
        sm = dict(raw.get("state_machine") or {})
        for key in ("key", "bypass"):
            sm.setdefault(key, builtin_sm.get(key))
        for key in ("openers", "transitions", "feedback_limit"):
            # 缺一即无法判定转移 → 兜底（空表 = 谁都发不出去，那不是「跟随服务端」）
            if not sm.get(key):
                sm[key] = builtin_sm.get(key)
        raw["state_machine"] = sm
        return cls(raw, source="server")

    # ── 派生视图 ────────────────────────────────────────────
    def type_names(self) -> List[str]:
        return [str(t["name"]) for t in self.types]

    def canonical(self, name: str) -> str:
        """线上类型名 → 契约主名（`done` → `deliver`）。未声明的名字原样返回。"""
        return self.aliases.get(name, name)

    def canonical_group(self, names) -> frozenset:
        """把一组（按契约主名写的）类型名规范化。

        成员比较**一律先过这里** —— 契约把 `done` 改名成 `deliver`（或反向）
        时，代码里的字面量不必跟着改。
        """
        return frozenset(self.canonical(str(n)) for n in names)

    def ordered(self, names) -> List[str]:
        """规范化 + 去重 + 保序（说明文案用）。"""
        out: List[str] = []
        for n in names:
            c = self.canonical(str(n))
            if c not in out:
                out.append(c)
        return out

    def enum(self) -> List[str]:
        """模型可选的类型菜单：声明类型 + 声明过的兼容别名（去重、保序）。"""
        out = self.type_names()
        for alias in self.aliases:
            if alias not in out:
                out.append(alias)
        return out

    def summary(self, name: str) -> str:
        info = self._info.get(name) or self._info.get(self.canonical(name)) or {}
        return str(info.get("summary") or "")

    def type_info(self, name: str) -> Dict[str, Any]:
        return self._info.get(name) or {}

    def allowed_after(self, last: Optional[str]) -> List[str]:
        """某状态之后允许的下一类型集（真源转移表；无状态 = 开启集）。

        输出为**契约主名视图**：`done` 折进 `deliver` 并去重（真源里 `reply`
        的转移表同时列了 `deliver` 与 `done`，两者本就是同一类型）。
        """
        if not last or last in self.bypass:
            return self.ordered(self.openers)
        return self.ordered(self.transitions.get(last, []))

    def breaking_types(self) -> List[str]:
        return [n for n in self.type_names() if self.type_info(n).get("breaking")]

    def strict_types(self) -> List[str]:
        return [n for n in self.type_names() if self.type_info(n).get("tolerance") == "strict"]

    def closing_types(self) -> List[str]:
        """闭合型（收尾型）类型名 —— `closes_conversation` 为真的那些（**派生，不手抄**）。

        v4.6「投递归属」的判据词汇：闭合型只能**声明**、不能直发（见 `closing_type_names()`）。
        """
        return [n for n in self.type_names() if self.type_info(n).get("closes_conversation")]

    def state_machine_lines(self) -> List[str]:
        """状态机说明（**派生**：由转移表/开启集/绕行集/上限生成，不手写）。"""
        lines = ["  开启新会话：" + " / ".join(self.ordered(self.openers))]
        if self.bypass:
            lines.append("  绕过状态机：" + " / ".join(self.ordered(self.bypass)))
        merged: Dict[tuple, List[str]] = {}
        for state in self.type_names():
            if state in self.bypass:
                continue
            allowed = tuple(self.allowed_after(state))
            merged.setdefault(allowed, []).append(self.canonical(state))
        for allowed, states in merged.items():
            head = " / ".join(self.ordered(states))
            body = " / ".join(allowed) if allowed else "（终态：对话已关闭，不可再回）"
            lines.append(f"  {head} → {body}")
        lines.append(f"  反馈上限：feedback ≤ {self.feedback_limit} 次（超出须用 deliver 收尾）")
        return lines

    def describe(self) -> Dict[str, Any]:
        """结构化快照（只读契约查询的主体）。"""
        return {
            "contract": self.source,
            "fingerprint": self.fingerprint,
            "protocol_version": self.protocol_version,
            "enum": self.enum(),
            "types": [
                {
                    "name": n,
                    "summary": self.summary(n),
                    "opens_conversation": bool(self.type_info(n).get("opens_conversation")),
                    "closes_conversation": bool(self.type_info(n).get("closes_conversation")),
                    "bypasses_state_machine": bool(self.type_info(n).get("bypasses_state_machine")),
                    "tolerance": self.type_info(n).get("tolerance") or "",
                    "breaking": bool(self.type_info(n).get("breaking")),
                }
                for n in self.type_names()
            ],
            "state_machine": {
                "key": self.sm_key,
                "openers": self.ordered(self.openers),
                "bypass": self.ordered(self.bypass),
                "feedback_limit": self.feedback_limit,
                "transitions": {
                    self.canonical(k): self.ordered(v) for k, v in self.transitions.items()
                },
                "lines": self.state_machine_lines(),
            },
            "deprecated_aliases": [
                {"alias": a, "canonical": c} for a, c in self.aliases.items()
            ],
            "required_fields": list(self.raw.get("required_fields") or ["to", "content"]),
            "breaking_types": self.breaking_types(),
            "strict_types": self.strict_types(),
        }

    def agent_face(self) -> Dict[str, Any]:
        """工具面（MCP `tools/list` 的等价物）：enum + 说明，全部由契约派生。

        `description` = 派生的类型/状态机/别名段 + **本地版本化**的交付纪律。
        """
        lines = [
            "A2A Flute message type（契约来源 "
            + self.source
            + (f"，协议 {self.protocol_version}" if self.protocol_version else "")
            + "；类型集与状态机由契约派生，勿手改）："
        ]
        for n in self.type_names():
            lines.append(f"  {n}  → {self.summary(n)}")
        if self.aliases:
            lines.append("  别名：" + "；".join(
                f"{a} → {c}（deprecated 兼容别名，与主名完全等价，改名不改变语义）"
                for a, c in self.aliases.items()
            ))
        lines.append("完整状态机（派生）：")
        lines.extend(self.state_machine_lines())
        strict = self.strict_types()
        if strict:
            lines.append(
                "  严格类型（tolerance=strict，须由适配器显式声明，否则服务端拒收）："
                + " / ".join(strict)
            )
        lines.append("🔴 A2A 交付纪律（三条；本地版本化保留，不被派生覆盖）")
        lines.extend(
            "  " + d.format(feedback_limit=self.feedback_limit)
            for d in A2A_DELIVERY_DISCIPLINE
        )
        closing = self.closing_types()
        if closing:
            lines.append(
                "🔴 投递归属（v4.6，派生）：收尾型（"
                + " / ".join(self.ordered(closing))
                + f"）**只能声明、不能直发** —— 用 action='{CLOSURE_ACTION}'"
                "（target + flute_type + message）；框架在**回合边界**写出一次。"
                "重复声明以最后一次为准；**无声明 ⇒ 什么都不写**（宁可静默，不猜类型）。"
            )
        openers = self.ordered(self.openers)
        if openers:
            lines.append(
                "🔴 创建权（v4.15，派生）：开新会话（"
                + " / ".join(openers)
                + "）**只有本体（人类会话）可直发**；由 A2A 入站唤醒的回合＝分身，"
                "只能回派活方（feedback / reply）或 declare 收尾 —— 分身开新会话被本地拒"
                f"（code: {AUTHORITY_REFUSAL_CODE}）。本体行为逐字不变。"
            )
        lines.append(f"契约指纹：{self.fingerprint or '（内置兜底契约，尚未握手）'}")
        lines.append(A2A_IRON_RULE)
        return {
            "enum": self.enum(),
            "description": "\n".join(lines),
            "contract": self.source,
            "fingerprint": self.fingerprint,
            "protocol_version": self.protocol_version,
            "feedback_limit": self.feedback_limit,
        }


# 生效契约（模块级单例）：默认内置兜底，握手后切成服务端派生，断连切回。
BUILTIN_CONTRACT = FluteContract(BUILTIN_CONTRACT_RAW, source="builtin")
_active_contract: "FluteContract" = BUILTIN_CONTRACT
# 契约变更订阅者（工具面刷新 schema 缓存用；对应 MCP 按需 `tools/list`）
_contract_listeners: List[Any] = []


def get_contract() -> "FluteContract":
    """当前生效契约（服务端派生 or 内置兜底）。"""
    return _active_contract


def set_contract(contract: Optional["FluteContract"]) -> None:
    """切换生效契约并通知订阅者。

    传 None = 回到内置兜底契约（断连 / 老服务端 / 重连作废）。
    订阅者刷新失败**绝不**连累握手与收发。
    """
    global _active_contract
    _active_contract = contract or BUILTIN_CONTRACT
    for fn in list(_contract_listeners):
        try:
            fn(_active_contract)
        except Exception:  # noqa: BLE001
            logger.debug("[flute] contract listener failed", exc_info=True)
    logger.info(
        "[flute] 契约生效 contract=%s fingerprint=%s version=%s types=%d",
        _active_contract.source,
        _active_contract.fingerprint or "(none)",
        _active_contract.protocol_version or "?",
        len(_active_contract.type_names()),
    )


def add_contract_listener(fn) -> None:
    """订阅契约变更（幂等）。"""
    if fn not in _contract_listeners:
        _contract_listeners.append(fn)


def agent_face() -> Dict[str, Any]:
    """工具面契约（派生 + 本地纪律）—— 供 `send_message` 生成 `flute_type`。"""
    return _active_contract.agent_face()


def describe_contract() -> Dict[str, Any]:
    """只读契约查询（MCP `tools/list` 的等价物）。

    不加载任何技能即可问：**服务端认哪些类型 / 状态机是什么 / 有哪些废弃别名 /
    纪律是什么 / 契约指纹是多少 / 与本地兜底差在哪**。
    返回体自带 `contract=server|builtin` + `fingerprint` —— 漂移一眼可见。
    """
    active = _active_contract
    builtin = BUILTIN_CONTRACT
    declared = set(active.type_names())
    base = set(builtin.type_names())
    out = active.describe()
    # 指纹标 `(none)` 而非空串：`contract=builtin fingerprint=(none)` 可直接 grep，
    # 「用的是内置兜底」这件事不会因为字段为空而被误读成「忘了填」。
    out["fingerprint"] = active.fingerprint or "(none)"
    out.update({
        "adapter": {"name": ADAPTER_NAME, "version": ADAPTER_VERSION},
        "capabilities": dict(ADAPTER_CAPABILITIES),
        "builtin": {
            "contract": "builtin",
            "protocol_version": builtin.protocol_version,
            "fingerprint": builtin.fingerprint or "（内置兜底，无服务端指纹）",
        },
        "discipline": [
            d.format(feedback_limit=active.feedback_limit) for d in A2A_DELIVERY_DISCIPLINE
        ],
        "iron_rule": A2A_IRON_RULE,
        "diff_vs_builtin": {
            "missing_types": sorted(base - declared),
            "extra_types": sorted(declared - base),
            "fingerprint_match": bool(active.fingerprint)
            and active.fingerprint == builtin.fingerprint,
            "identical": (
                declared == base and active.aliases == builtin.aliases
                and active.transitions == builtin.transitions
            ),
        },
    })
    return out


# 适配器**本地能力声明**（不是契约本身）：握手时用它回答「我实现了哪些类型」
# （`hello_ack.claimed_types`）与「服务端声明的类型我是否全覆盖」。
# 契约（服务端认什么）见上面 FluteContract —— 二者刻意分开：一条是「我说我行
# 什么」，一条是「服务端认什么」，混在一起就再也分不清缺口责任在谁。
_FLUTE_TYPES = frozenset(BUILTIN_CONTRACT.type_names())



def _post_progress_in_background(url: str, payload: bytes, headers: dict,
                                 conversation_id: str, tool_name: str) -> None:
    """后台线程里投递一条进度（`POST …/progress`）。

    进度是「礼貌」不是「契约」：任何异常都只记 debug，绝不回传给回合。
    用 urllib 而不是 aiohttp —— 这里没有事件循环，也不需要连接复用。
    """
    try:
        import urllib.request
        req = urllib.request.Request(
            url, data=payload,
            headers={"Content-Type": "application/json", **(headers or {})},
            method="POST")
        with urllib.request.urlopen(req, timeout=5) as resp:
            if resp.status in (200, 204):
                return
            logger.debug("[flute] 进度上报未写入 HTTP %s conv=%s tool=%s",
                         resp.status, conversation_id, tool_name)
    except Exception as exc:   # 网络 / 超时 / 序列化：一律静默
        logger.debug("[flute] 进度上报失败 conv=%s: %s", conversation_id, exc)


def _normalize_type(msg_type: str) -> str:
    """Map a wire type name onto its canonical state-machine name（契约派生）。

    deliver / done 是同一类型的两个名字。内部状态机（_check_type / _update_state /
    _story_state）只认**契约主名**，否则同一个 Story 会因两个名字各写一套转移
    判定而错乱。线上报文保留原样 —— 出站 body 不改写（用户发 deliver 就发 deliver）。
    """
    return get_contract().canonical(msg_type)


def _canonical_group(names) -> frozenset:
    """把一组（按契约主名写的）类型名规范化到当前契约 —— 契约改名无需改字面量。"""
    return get_contract().canonical_group(names)


# ── 出站被拒：拒绝原文必须留下 ───────────────────────────────────────────
# 牧笛服务端的 4xx/5xx body 是**写给发送方模型看的一句话**（缺什么 / 谁的错 /
# 怎么修）。过去它只被塞进 SendResult.error，日志里只剩下 `HTTP 400` —— 现场
# 取证时无从知道为什么被拒。摘要（单行、限长）进日志；原文仍按原样回传调用方。
_REJECTION_SUMMARY_LIMIT = 300


def _summarize_rejection(text: Any, limit: int = _REJECTION_SUMMARY_LIMIT) -> str:
    """把服务端拒绝 body 压成**一行**摘要（日志用）。空 body 也要留下痕迹。"""
    collapsed = " ".join(str(text or "").split())
    if len(collapsed) > limit:
        collapsed = f"{collapsed[:limit]}…(+{len(collapsed) - limit}字)"
    return collapsed or "(空 body)"


# Inbound types that trigger Agent routing. `deliver` 与 `done` 同在集合内（同一类型）。
# `request` **已启用入站路由**（v1.3 定稿，2026-10-03）—— 语义是「人类意图经对端
# 转述过来的一条需求」，**不是 story**。此前它被本闸门判 `not_routable`，于是
# 「握手自报支持 request」与「实际路由拦掉」口径不一致，需求静默消失（三次复发）。
# 判据边界（本次只解放两条，别扩）：
#   · 判据 A —— **进 Agent 上下文**（分身能读到正文，而不只是一条告警）
#   · 判据 B —— **要动作**（对端在等本端这一轮）
#   **不自动建 Story**：判据 C（request → 新建 story）留专项，是否推进/新建由**本体**判断。
#   **不改出站类型推导**：路由 ≠ 改变「入站类型 → 出站默认类型」的既有映射。
# 仍不触发路由的类型（chat / answer）同样**不得静默丢弃**：走
# _report_unhandled_inbound() 的告知路径。
_ROUTING_TYPES = frozenset({"task", "feedback", "reply", "deliver", "done", "query", "request"})

# 入站**不需要回话**的类型（**轴一「是否回话」= 否**），已知终态:
#   chat   — 纯 FYI，不参与状态机
#   answer — 咨询的答复，收到即代表该对话已由 answer 关闭
#
# ⚠️ 「不需要回话」≠「不需要知道」（**轴二「是否可达」**）。这两个类型**同样必须可达**，
# 二者是**两件独立的事**（用户裁定）：
#   · 轴一（本集合决定）：**是否派发事件 / 是否回话** —— answer/chat 一律**不派发、零出站**。
#   · 轴二（与类型**无关**，对所有入站成立）：**内容必须可达** ——
#       ① 进 Agent 上下文：被动注入腿 `_pending_context_content_notice()`（前缀 + 发送方 + 原文，
#          并显式写明「无需动作、无需回话」）；
#       ② 人类可见：`_notify_unhandled_inbound()` 的 `kind=context_only` 分支
#          （复用 `_bridge_to_feishu_v2` 腿），把原文带上。
# 旧实现把轴二当成轴一的派生（「无需动作 ⇒ 无需知道」）⇒ answer/chat 只剩一行 DEBUG，
# 人与 Agent 两头都拿不到内容（2026-10-03 实测：msg 4512 answer 的答复正文 0 命中）。
# 判据边界（**勿扩**）：本集合只决定「是否派发 / 是否回话」，**不**决定「是否可达」。
_SILENT_INBOUND_TYPES = frozenset({"chat", "answer"})

# 会**回显** story_id 的类型（**契约主名**）：本会话若从对端收到过 story_id，
# 这几类出站把原值带回去（体系内链路的上下文连续性）。
# v4.8: 该集合**不再**决定出站类型 —— 旧版「无 story_id ⇒ 强制降级 chat」已删除
# （见 send() 内 v4.8 段注释）。
# 成员比较一律先过 `_canonical_group()`，因此契约把 `done` 改名成 `deliver`
# （或反向）时这里一个字都不用改。
_STORY_BOUND_TYPES = ("task", "feedback", "reply", "deliver")

# 需要继承 conversation_id 的回复类型（**契约主名**）。
# 注意：`chat` 不在其中 —— 框架层提示（框架自造的过程提示）绝不允许挂进业务会话。
_CONV_INHERIT_TYPES = ("feedback", "reply", "deliver", "answer")

# ── v4.2 框架层提示 vs 业务回复：出站类型**来源必须显式** ─────────────────
# 背景（2026-09-15 线上故障）：
#   网关 busy-ack（正文「⚡ Interrupting current task…」）走 send() 时没有显式类型，
#   于是落到下面「按入站类型继承」的默认分支：入站 query → 出站 answer；又因 answer
#   属于 _CONV_INHERIT_TYPES，顺带继承了入站 conversation_id →
#   服务端记 `query_replied=1 / last_type=answer`（**占位即闭合**），
#   随后真正的业务 answer 被 409 conversation_limit 拒收（假闭合，答案从未送达）。
# 判据：**框架层提示不是业务回复。**
#   * 一律以 chat 出站 —— FYI：不参与状态机、不校验、不计数
#   * 不继承 conversation_id / story_id —— 零会话副作用（不置 query_replied、
#     不写 last_type）
#   * 派发方必须**显式**声明（metadata["framework_hint"]），不得靠继承猜
# 除框架提示外，入站类型 → 出站默认类型的映射保持不变（业务回复仍走 query→answer）。
# 依据：见上方背景（框架层提示**不是**业务回复）。
FRAMEWORK_HINT_KEY = "framework_hint"
FRAMEWORK_HINT_TYPE = "chat"

# ── v4.3 过程叙述 / 工具调用叙述：**不出站** ─────────────────────────────
# 判据（2026-09-16 定）：
#   **只有「最终的回复」才是真正的回复消息；网关自动产生的消息（占位符/通知）与
#   工具调用（进度提示/过程叙述）应当被跳过。**
# 背景（2026-09-16 线上取证）：对端 Agent 的中间自述
#   「I'll start by locating my original design doc…」（2026-09-13 12:38:41）
#   「Let me verify the current state and locate…」（2026-09-13 12:56:15）
# 被当成「智能体的回答消息」投给了牧羊人。链路（基线 c4311ada94）：
#   agent/conversation_loop.py:3893 _emit_interim_assistant_message
#   → gateway/run.py:14381 (_interim_assistant_cb) → stream_consumer.py:646
#   → stream_consumer.py:1100 _send_commentary → 本函数
# 这条出站**没有声明内容类别**，于是落进下面「按入站类型继承」的默认分支 ——
#   入站 query ⇒ 出站 answer（终态，占位即闭合）、入站 feedback ⇒ 出站 reply；
#   又因二者 ∈ _CONV_INHERIT_TYPES，顺带继承 conversation_id
#   ⇒ **过程内容走了业务回复的通道**（与 busy-ack 同源）。
# 处置：**跳过**（不发）。与框架层提示的区别：
#   * 框架层提示（busy-ack / 通知）→ 仍要送达，但以 chat（FYI）出站；
#   * 过程叙述（内部独白 / 工具调用叙述）→ **不送达**，留痕即可。
# 留痕（跳过 ≠ 静默；「出站失败要响，误发要有痕」）：日志 + 有界留痕队列
#   （get_skipped_process_narration()），任何一层都能答「为什么没发」。
# 派发方必须**显式**声明（metadata["process_narration"]），不得靠适配器猜内容
#   类别 —— 与 FRAMEWORK_HINT_KEY 同样的契约形态。
# 非牧笛平台忽略这个键（它们只读自己认识的 metadata 键），因此过程叙述在 Telegram
#   等平台照旧可见，不受影响。
PROCESS_NARRATION_KEY = "process_narration"
# 上游原生等价信号：新基 `gateway/stream_consumer.py` 给 interim commentary 的
#   metadata 就是 `{"_interim_send": True}`（同一语义，名字不同）。**双认** ——
#   生产者侧无需知道本地键名，本地键也不必依赖上游改名（见 send() 最前面的闸）。
INTERIM_SEND_KEY = "_interim_send"
# 跳过的原因串（写进 SendResult.raw_response / 留痕队列，供上层判读）
PROCESS_NARRATION_SKIP_REASON = "process_narration_not_an_agent_reply"
# 留痕队列上限（内存态，FIFO 淘汰最旧；绝不静默丢弃，但也不无限增长）
SKIPPED_NARRATION_MAX = 200

# 会话开启型（**规范名**）：收到即代表对方开了一轮「我等你回」的会话。
# v4.2 并发可见性用：同一目标短窗口内两条 query 各自开独立 conversation 时，
# 前一条必须被「看见」——不得静默悬挂（见本文件 _track_open_conversation）。
_CONV_OPENING_TYPES = ("query", "request")
# 会话闭合型（**契约主名**）：自己的业务答复落地 / 对方终态 → 该会话不再「未闭合」。
_CONV_CLOSING_TYPES = ("answer", "deliver")

# ══════════════════════════════════════════════════════════════════════
#  v4.7 · A2A 会话归属：conversation_id 纳入会话键 + 按会话建索引 + 自动回投校验
# ══════════════════════════════════════════════════════════════════════
# 背景（线上一次 request/deliver 往返故障）：
#   一条 **request** 让对端**被唤醒两次**（同一协作开了两个分身）。链路：
#     先  本端 request           → 牧笛台账记一条（带 conversation_id）
#     后  对端 deliver           → 本该投回**发起会话**，却落进一个早已存在的旧会话
#                （会话键 `agent:main:flute:direct:dm:…:shepherd:muyangren:default`
#                  —— 键里**没有** conversation_id，同一对端所有无 story 的入站
#                  共用一个本地会话）
#     再  那个旧会话的 agent 回了它 → 框架**自动回投**出站
#                → 类型继承成 `chat` ⇒ 不继承 conversation_id ⇒ 服务端判为**新会话**
#                ⇒ 对端把这条 `chat` 当**新需求**再唤醒一次（第二次唤醒）
# 判据：**一个 A2A 会话 = 一个本地会话。**
#   不是「一条消息一个会话」（那会让每条消息各开一会话，见 _build_message_event
#   里 v2.0 关于 auto-generated story_id 的取舍注释），也不是「一个对端一个会话」。
# 三条腿，全部落在适配器：
#   ① 会话键带 conversation：`SessionSource(thread_id=conversation_id)` —— 借 Hermes
#      `build_session_key` 已有的 thread 维度（"thread_id further differentiates
#      threaded DMs / threads within the same chat"）实现按会话隔离。
#   ② 索引键改 `(sender, conversation_id)`：story / origin / 入站类型按**会话**查。
#      旧的三张 `sender → 值` 映射保留为「会话未知时的兜底」；同对端两个会话时它们
#      必然互相覆盖（线上那次串线的直接成因），因此**只作兜底**、不再作首选。
#   ③ 自动回投校验归属：**只发「本会话欠对端的那一条」**。终态入站（deliver / answer
#      / chat）表示本会话**不欠**对端任何回复 ⇒ 自动回投**不得**进对端通道 —— 进了
#      就是在对端造一条 inbound，等于第二次唤醒。
# 设计依据：A2A 会话归属的验收判据（会话键带 conversation_id + 按会话建索引 + 自动回投校验）

# 服务端会话号格式。**唯一出处是服务端**：`cv_` + ULID（`app/unified_model.py`：
# ``CONVERSATION_PREFIX = "cv_"``，另认归集会话 ``cv_legacy``）。历史上曾有
# ``conv-`` 形状，保留以兼容旧服务端 —— 两边都要认，否则线上真实会话号判不出来，
# 会话维度整条失效（进度的对话归属、出站挂 conversation_id 全靠它）。
# 只认这些形状，避免把别的线程标识误当会话号（例如网关为其他平台塞进 metadata 的 thread_id）。
_CONV_ID_PREFIXES: "tuple[str, ...]" = ("cv_", "conv-")

# 终态入站类型（**规范名**）：收到即代表「本会话不欠对端任何回复」。
#    chat    — 纯 FYI，不参与状态机
#    deliver — 交付即终态（别名 done 归一化后同此）
#    answer  — 咨询已答完，对话关闭
# 自动回投（出站类型由入站类型继承而来的那条路）遇到它们必须**不发**。
#
# ⚠️ 词表未变（仍是「终态 = 不欠回复」的一一对应），但**适用面**自 v4.12 起变窄：
#    本集合只对**人类角度**（入站 `origin = feishu:*`）生效；A2A 角度
#    （`origin = flute:*` / 归属未知）**无条件**不回投 —— 见下方 v4.12 段。
_NO_REPLY_INBOUND_TYPES = ("chat", "deliver", "answer")

# 自动回投被拦的原因串（写进 SendResult.raw_response / 留痕队列，供上层判读）
AUTO_RETURN_SKIP_REASON = "conversation_closed_no_auto_return"

# ══════════════════════════════════════════════════════════════════════
#  v4.12 · 回投的适用面：按入站 `origin` 分角度（唯一判据轴）
# ══════════════════════════════════════════════════════════════════════
# 「回投」= 回合末响应自动回传（auto-return）。判据（2026-10-05 用户裁定
# 「两个角度的回投腿应该不一样」）：
#
#   · **人类角度**（入站 `origin = feishu:*`）—— 回合末文本**就是**对人类的回答
#     ⇒ 回投**必要且正确**；行为**逐字不变**（仍走上方的类型判据）。
#   · **A2A 角度**（入站 `origin = flute:*`）—— 对端是**另一个智能体**，没有人类在旁
#     等回合末文本；回合末文本是**产出物**（deliverable），不是**回执**。对端的回执
#     只由**显式协议消息**承担 ⇒ 回投**无条件不适用**（**不**叠加「本回合是否已发
#     终态」之类的次级条件 —— 那只是把一条语义错误的腿调窄，不是修好它）。
#   · **归属未知**（`origin` 缺失 / 既不是 feishu 也不是 flute）—— **不发明角度**，
#     保持旧行为：与「归属未知不替旧键体系裁决」同一条既有纪律；无入站语境的出站
#     （cron / 单机发送）也落在这里，它们本来就**不是回投**。
#
# 为什么换轴：旧判据问的是**静态问题**「这条入站按类型该不该回话」—— 它是为**人类
#   聊天**写的（人类问 ⇒ 这一轮的最终文本就是回答），被 A2A **复用**了。A2A 上要问
#   的是**角度问题**「这个角度需要回投吗」。判据所需的事实（`origin`）早已随消息
#   到达并按下标记好（`_origin_by_conv` / `_origin_by_sender`），只缺有人去用。
#
# 有意接受的后果：A2A 角度下若本轮**没有**发出显式协议消息，对端**收不到**回合末
#   文本 —— 但该会话会留在**未闭合可见面**上（`_unclosed_conversation_notice()` 在
#   下一轮告知「你还欠一条答复」），由**智能体自己**补一条显式回复，而不是框架替它
#   发一条。「『没答』可以是事实，『没人知道没答』不能是事实。」
#
# 显式声明 `flute_type` / `msg_type` 的出站**不受本段影响** —— 那条路不是回投。
HUMAN_ORIGIN_PREFIX = "feishu:"
# A2A 角度（对端是另一个智能体）的 origin 前缀。
A2A_ORIGIN_PREFIX = "flute:"
# A2A 角度回投被拦的原因串（同 AUTO_RETURN_SKIP_REASON 的用法：raw_response / 留痕）
A2A_NO_AUTO_RETURN_SKIP_REASON = "a2a_angle_no_auto_return"

# ══════════════════════════════════════════════════════════════════════
#  v4.15 · 创建权闸：谁有权「开新会话」（A2A 分身无创建权）
# ══════════════════════════════════════════════════════════════════════
# 设计真源：安全闸全链路 §九（两轴判据：是否回话 / 是否可达）。
#   跨端参照：flow 侧 `shepherd/flow/story_owner.py::may_create_story`
#   ＋ `shepherd/tools/send_message.py::_authority_refusal`。
#
# 一句话：**由 A2A 入站唤醒的回合（＝分身）不得开新会话**（`task` / `request` / `query`）；
#   本体（人类会话）逐字不变；判不出时取「不挡本体」方向，但**必须留痕、不得静默降级**。
#
# 判据的**唯一真源**是本回合会话的来源平台 —— 框架每回合绑定的会话寄存器
#   `HERMES_SESSION_PLATFORM`（`gateway/run.py::_set_session_env` →
#   `gateway/session_context.py::set_session_vars`）。它**就是**适配器写进
#   `SessionSource(platform=Platform("flute"))` 的同一个事实：框架按它建会话键、适配器按
#   它建会话、本闸按它判身份 —— **一份事实的三个视图，不是三套识别**。
#
# 🔴 明确禁止用 `origin` 判身份：`origin` 答的是另一个问题 ——「这条链**最初**从哪开始」，
#   且会**透传**上游 `feishu:`（flow `origin.py` 首段自陈）⇒ 一条由人类在 A2A 上游发起、
#   经对端转来的 `request`，其 `origin = feishu:*` ⇒ 用 origin 判身份会把「分身本回合」
#   误判成「本体」＝ F3 形态（识别降级成 human ⇒ 闸被放行）。
#   两个问题各有唯一真源、互不冒充：v4.12 角度闸（`_auto_return_skip_reason`）答「回合末
#   文本该不该自动回投」；本闸答「这个回合有没有资格开新会话」。二者**可以不一致**
#   （上游人类发起的 A2A 链：platform=flute 而 origin=feishu:*）；**裁决口径 = 以 platform
#   为准**（保守方向 = 按分身处理），不一致写进留痕 `reason_detail`，不改 v4.12。
#
# 三态断言（每态方向写死，不许静默降级）：
#   · `flute`          ⇒ 分身 ⇒ **拒**开新会话类；留痕 `decision=refused`。
#   · 非空且非 flute   ⇒ 本体 ⇒ **放行，行为逐字不变**；留痕 `decision=allowed`。
#   · 空（无会话语境：CLI / cron / 单测 / 直接调 handler）⇒ `unknown` ⇒ **放行** ＋
#     **强制留痕**（记 `unknown`，**禁止写成 `human`**）＋ 开新会话类必须**一次性告警**。
#
# 为什么 unknown 取放行（而不是拒）：`unknown` 的真实含义是「**没有会话语境**」，它
#   **不是**「A2A 唤醒但没认出来」—— Hermes 直接消费牧笛帧、**没有「桥接成另一种平台
#   形态」这一步** ⇒ 结构上**不存在** F3；flute 会话的平台分量由适配器自己写死
#   （`Platform("flute")`），**丢不了**。挡 `unknown` 的代价是把本体的自发发起（cron 定时、
#   CLI、后台任务）全部冻死 —— 与 flow `may_dispatch` 同纪律：**保守分支往「不挡住本体」
#   偏，不往「放行分身」偏**。但 unknown 必须被看见（静默正是 F3 的性质）。
ACTOR_PLATFORM_FLUTE = "flute"
#: 判不出时的身份名（**绝不写成 human**）。
ACTOR_UNKNOWN = "unknown"
#: 拒绝码：结构化拒绝信封的机器可读位（与 flow 侧口径同名）。
AUTHORITY_REFUSAL_CODE = "incarnation_may_not_open_conversation"
#: 创建权留痕队列上限（有界 FIFO，同 SKIPPED_NARRATION_MAX 一族）。
CREATION_TRACE_MAX = 200
#: 留痕里的 `decision` 取值（**双向：放行与拒绝都记** —— 同 flow `story_owner_log` 纪律）。
DECISION_ALLOWED = "allowed"
DECISION_REFUSED = "refused"
DECISION_UNKNOWN = "unknown"

# ══════════════════════════════════════════════════════════════════════
#  v4.6.0 · 投递归属：收尾单一写者 ＋ 声明制 ＋ 禁直发闭合型 ＋ 幂等键
# ══════════════════════════════════════════════════════════════════════
# 协议真源：牧笛仓库 `docs/protocol.md` §七·六「投递归属」＋
#   `spec/protocol.yaml · delivery_ownership`（契约 4.6.0 随握手下发）；
# 适配器侧实现约定：`shepherd-flow/docs/design/flute-adapter.md`。
#
# 一句话：**收尾由框架写一次，模型只声明。**
#
#   收尾（closure）= 对「开启 / 延续本次交互」的那条答复 —— 回合的终点。
#   动作（act）    = 非收尾的对外行为（开新会话 / 跨会话通知 / 给第三方投递）。
#   闭合型（closed type）= 契约里 `closes_conversation` 为真的类型（**派生，不手抄**）。
#
# 四件事（对应 design §3.1–3.4）：
#   ① **收尾走框架投递**：A2A 角度（`origin = flute:*`）回合末的散文**不写出去**；
#      收尾由宿主投递管线（`send_final_ledgered` → `send()`）在**回合边界**写出
#      **一次** —— 因而进得了投递台账（先记欠账 → 发 → 结算 → 失败可重投）。
#   ② **声明制**（`declare_closure`）：模型表达收尾用「只声明不发送」的接口
#      （目标会话 ＋ 收尾类型 ＋ 正文）。多次声明 ⇒ **最后一次为准**；
#      **无声明 ⇒ 什么都不写**，该会话留在「未闭合」可见面上（可查 ＋ 注入下一轮
#      上下文）。🚫 **不得**从入站类型 / 最近类型**推断**收尾类型。
#   ③ **禁直发闭合型**：**工具层**（`tools.py`）本地拒绝直发 `deliver` / `answer` /
#      `done`，并把正确姿势作为错误信息回给模型；开新会话（`task` / `request` /
#      `query`）、跨会话或对第三方投递、通知（`chat`）仍可直发。
#   ④ **幂等键**（`msg_id`）：每条出站带稳定键（**会话 ＋ 类型 ＋ 内容摘要**派生），
#      **重投用同一个键** —— 服务端按 `(sender, msg_id)` 去重 ⇒ 重投永远安全；
#      回执把 `msg_id` 原样回带（4.6.0 加法字段）供发送方对账。
#
# 兼容窗口：旧的回投判据（按角度 / 按类型 / 按已闭合 / 按归属接手）**冻结不发展** ——
#   本段**不新增**判据，只把 A2A 角度那条腿从「无条件不发」改为「**有声明就写声明、
#   没声明才不发**」（同一处决定，不是又叠一条条件）；人类角度逐字不变。
#   摘除清单见 `shepherd-flow/docs/design/flute-adapter.md` §3.6。
CLOSURE_ACTION = "declare"                        # 工具面 action：只声明不发送
CLOSURE_DECLARATION_KEY = "closure_declaration"   # metadata 来源标记（本条 = 框架代写声明）
CLOSURE_REQUIRES_DECLARATION_CODE = "closure_requires_declaration"
DECLARATION_MAX = 50                              # 声明表上限（有界 FIFO，绝不无界增长）
# 出站 body 的幂等键字段名 —— 服务端真源 `delivery_ownership.idempotency_key`（= msg_id）
MSG_ID_FIELD = "msg_id"
MSG_ID_DIGEST_CHARS = 32                          # 幂等键长度（sha256 前缀）


def closing_type_names() -> List[str]:
    """闭合型类型名（**派生**自契约 `message_types[].closes_conversation`，不手抄）。"""
    try:
        return get_contract().closing_types()
    except Exception:  # 契约读取失败不得让「禁直发」判据失去依据
        logger.debug("[flute] 闭合型派生失败（退回内置清单）", exc_info=True)
        return ["answer", "deliver", "done"]


def is_closing_type(name: str) -> bool:
    """该类型是不是闭合型（`done` 等别名先归一化到主名再比）。"""
    return bool(name) and _normalize_type(name) in _canonical_group(closing_type_names())


def closure_direct_send_error(desired_type: str) -> str:
    """「直发闭合型」的本地拒绝文本：**有码、有理由、给正确姿势**（模型据此自我纠正）。"""
    allowed = " / ".join(closing_type_names())
    return (
        f"投递归属纪律（{CLOSURE_REQUIRES_DECLARATION_CODE}）：`{desired_type}` 是收尾型"
        f"（闭合型：{allowed}），**只能声明、不能直发**。请改用 action='{CLOSURE_ACTION}' 声明"
        "（同一 target / flute_type / message）：框架会在**回合边界**把它作为本次收尾写出一次。"
        "直接发送的收尾不在投递台账里 —— 失败即终结，没有重投路径。"
        "可以直接发送的是**动作**：开新会话（task / request / query）、跨会话或对第三方投递、"
        "通知（chat）—— ⚠️ 其中「开新会话」只有**本体（人类会话）**可直发；"
        "**分身只能回派活方**（feedback / reply），见创建权闸 v4.15。"
    )


def closure_direct_send_payload(desired_type: str) -> Dict[str, Any]:
    """工具层回给模型的拒绝载荷（结构化：码 + 理由 + 正确姿势 + 闭合型清单）。"""
    return {
        "code": CLOSURE_REQUIRES_DECLARATION_CODE,
        "error": closure_direct_send_error(desired_type),
        "rejected_type": str(desired_type or ""),
        "closing_types": closing_type_names(),
        "correct_posture": {
            "action": CLOSURE_ACTION,
            "flute_type": _normalize_type(str(desired_type or "")),
            "note": "同一 target / message 原样带上即可；重复声明以最后一次为准",
        },
    }


# ── v4.15 · 创建权闸的判据与拒绝载荷 ────────────────────────────────────────
# 自述段与三态断言见上方 v4.15 常量段。**判据只此一处**：适配器 `send()`（真门）与
# 工具层预检（`tools.py::_creation_gate`）都调这里的 `may_open_conversation()` ——
# 「同文件里两套识别 ⇒ 闸被静默放行」正是本卡铁律要防的形态（flow 侧 F3 的教训）。
#
# ⚠️ 与设计的一处**形式**偏离（口径未变，已在卡内 comment 报备）：方案写
#   `def may_open_conversation(self, desired_type)`（实例方法）；实际实现为**模块级函数**
#   —— 工具层预检没有适配器实例，而「判据只此一处」比「方法 vs 函数」更要紧。
#   适配器的 `send()` 调它取判定，再自行记留痕（实例态）。


class CreationDecision(NamedTuple):
    """创建权判据的返回值：``(allowed, actor, reason_code, reason_detail)``。

    ``reason_code`` 非空但 ``allowed=True`` 只有一种情形：``unknown``（无会话语境 ⇒ 放行
    但必须留痕 + 一次性告警）。``actor`` 取 ``flute`` / ``unknown`` / 来源平台名（本体）。
    """

    allowed: bool
    actor: str
    reason_code: str
    reason_detail: str


def is_opening_type(name: str) -> bool:
    """该类型是不是**开轮**类型（派生自契约 ``state_machine.openers``，不手抄菜单）。

    规范化（``done`` 等别名先折主名）由 ``canonical()`` 负责；与实例方法
    ``_is_opening_type`` **同一判据**（后者委托到本函数，全仓只有一份）。
    """
    if not name:
        return False
    try:
        contract = get_contract()
        return (
            contract.canonical(str(name))
            in contract.canonical_group(contract.openers)
        )
    except Exception:  # 契约读取失败不得让判据凭空成立
        logger.debug("[flute] 开轮类型判据不可用（契约读取失败）", exc_info=True)
        return False


def opening_types() -> List[str]:
    """开轮类型菜单（派生 + 规范化 + 保序）—— 说明文案与拒绝信封共用。"""
    try:
        contract = get_contract()
        return contract.ordered(contract.openers)
    except Exception:
        logger.debug("[flute] 开轮类型菜单派生失败（退回内置清单）", exc_info=True)
        return ["task", "request", "query"]


def _session_register(name: str) -> str:
    """读会话寄存器（``HERMES_SESSION_*``）的**稳定口**；读不到 ⇒ 空串（不猜）。

    读法与 ``tools/cronjob_job_args.py:63`` 同源（``get_session_env`` = ContextVar 优先、
    ``os.environ`` 兜底的 drop-in）。**fail-silent**：寄存器缺席不得让发射链路报错。
    """
    try:
        from gateway.session_context import get_session_env

        return str(get_session_env(name, "") or "").strip()
    except Exception:
        logger.debug("[flute] 会话寄存器不可读（%s）", name, exc_info=True)
        return ""


def session_actor() -> str:
    """本回合的发言身份：``flute``（分身）/ 来源平台名（本体）/ ``unknown``（无会话语境）。"""
    return _session_register("HERMES_SESSION_PLATFORM")


def counterparty_identity() -> Dict[str, str]:
    """派活方（唤醒帧的 ``(sender, conversation)``）—— **留痕字段 ＋ 拒绝文案**，不是硬判据。

    与适配器 ``_conv_key``（``(sender, conversation_id)``）**同一形状**：不另造键空间。
    """
    return {
        "user": _session_register("HERMES_SESSION_USER_ID"),
        "conversation": _session_register("HERMES_SESSION_THREAD_ID"),
    }


def may_open_conversation(desired_type: str) -> CreationDecision:
    """**创建权判据（唯一一处）**：这个回合有没有资格开新会话。

    flow 侧对应 ``story_owner.may_create_story`` ＋ ``send_message._authority_refusal`` 的
    「分身无创建权」那一条。三态方向写死（见 v4.15 常量段），**判不出时放行但留痕**。
    """
    actor = session_actor() or ACTOR_UNKNOWN
    if not is_opening_type(desired_type):
        # 不是开轮类型 ⇒ 本闸不管（回话 / 收尾 / 通知另由声明制与回投闸治理）。
        return CreationDecision(True, actor, "", "")
    if actor == ACTOR_PLATFORM_FLUTE:
        return CreationDecision(
            False, actor, AUTHORITY_REFUSAL_CODE,
            "本回合由 A2A 入站唤醒（会话来源 platform=flute）⇒ 本次发言身份＝分身；"
            f"`{desired_type}` 是开新会话，只有本体（人类会话）可以做。",
        )
    if actor == ACTOR_UNKNOWN:
        return CreationDecision(
            True, ACTOR_UNKNOWN, AUTHORITY_REFUSAL_CODE,
            "无会话语境（会话寄存器为空）⇒ **按放行处理**（不挡本体的自发发起），"
            "但如实记为 unknown（**禁止写成 human**）。一个 flute 发送里出现无法归因的"
            "开新会话，最大嫌疑是寄存器漏绑 ⇒ 一次性告警。",
        )
    return CreationDecision(True, actor, "", "")


def creation_refusal_error(desired_type: str) -> str:
    """「分身开新会话」的本地拒绝文本（可读 ＋ 判据是身份不是参数 ＋ 给本体放行指引）。

    「判据是身份不是参数」是照搬 flow 的措辞；flow 侧实测被拒后 12 秒内重试 5 次，
    故此处**追加**「本条已被拒，重试不会再变」。
    """
    peer = counterparty_identity()
    who = "、".join(f"{k}={v}" for k, v in peer.items() if v) or "（寄存器未给出派活方）"
    return (
        f"❌ 分身无创建权 · incarnation may not open a new conversation"
        f"（code: {AUTHORITY_REFUSAL_CODE}）\n"
        "判据是【身份】，不是参数 —— 换 target、换 flute_type、换正文，结果都一样；"
        "**本条已被拒，重试不会再变**。\n"
        f"你这一回合由 A2A 入站唤醒（会话来源 platform={ACTOR_PLATFORM_FLUTE}，"
        f"派活方：{who}），本次发言身份＝分身；"
        "task / request / query 是「开新会话」，只有**本体（人类会话）**能做。\n"
        "正确姿势（三选一，都不要再试上面那条）：\n"
        "  · 要推进这件事 ⇒ 交给本体：本回合的 request 已由框架中继给本体，"
        "并在下一轮注入「你还欠一条答复」；你只需 declare 收尾，不要重复应答。\n"
        "  · 要回派活方 ⇒ 用 feedback / reply（同一会话内回话，不是开新会话）。\n"
        "  · 确有新需求要发起 ⇒ 由**本体**发起（人类会话里逐字不变，"
        "task / request / query 照旧可直发）。\n"
        f"被拒类型：{desired_type}（开轮类型：{' / '.join(opening_types())}）"
    )


def creation_refusal_payload(desired_type: str) -> Dict[str, Any]:
    """工具层／适配器回给模型的拒绝载荷（结构化，**与 `closure_direct_send_payload` 并列**）。"""
    return {
        "code": AUTHORITY_REFUSAL_CODE,
        "error": creation_refusal_error(desired_type),
        "rejected_type": str(desired_type or ""),
        "actor": session_actor() or ACTOR_UNKNOWN,
        "opening_types": opening_types(),
        "counterparty": counterparty_identity(),
        "retry_will_not_help": True,
        "correct_posture": {
            "by": "owner",
            "routes": [CLOSURE_ACTION, ASK_TYPE, "reply"],
            "note": (
                "回派活方用 feedback / reply；收尾用 declare；"
                "开新会话只能由本体（人类会话）发起。"
            ),
        },
    }


# ══════════════════════════════════════════════════════════════════════
#  v4.16 · 收尾声明的**声明者归属**：只有 flute 回合能声明 flute 收尾
# ══════════════════════════════════════════════════════════════════════
# 事故（2026-10-07 真机实证，非推演）：一次入站 `request` 被「转述本体」后，**本体会话**
#   （feishu）与 flute 会话同时处理同一件事；本体会话出于「这条 A2A 请求需要收尾」的理解
#   去调用 `flute_send(action='declare')` ⇒ 声明被登进 flute 适配器的声明表，而**它自己的
#   回合末投递腿走的是 feishu** ⇒ 该声明在自己的回合边界**必然无人消费** ⇒ 结构性搁浅
#   （720 字交付正文静默未落地：投递台账无该条、对端也从未收到）。
#
# 根因（单一）：**声明的接受判据与消费点的归属轴不一致。**
#   消费点（`send()`）：只有**该会话**在回合末走 flute 时才取声明写出；
#   接受判据（旧）：只看**目标会话的 `origin`**，**完全没判「声明者是谁 / 声明者会话的平台」**
#   ⇒ 一个「回合末不走 flute」的会话可以成功声明，而它的声明必然无人消费。
#   与 v4.15 创建权闸**同族**（F8/F3）：判身份只看了「会话/透传属性」，没看「这件事是谁在发起」。
#
# 判据（唯一真源，与 v4.15 **同源**）：**声明者所在会话的平台** —— 框架每回合绑定的会话
#   寄存器 `HERMES_SESSION_PLATFORM`（`get_session_env`，与 `cronjob_job_args.py` 同源那份）。
#   🔴 **不得用透传 `origin`**：`origin` 答的是「这条链**最初**从哪开始」且会透传上游 `feishu:`，
#   用它判「谁在声明」会把「分身回合」误判成本体（v4.15 段已写明同一禁令）。
#
# 三态断言（每态方向写死，不许静默降级）：
#   · `flute`          ⇒ 本回合的回合末投递腿**就是** flute ⇒ 声明会被消费 ⇒ **放行**。
#   · 非空且非 flute   ⇒ 本体会话（feishu / …）⇒ 声明**无人消费** ⇒ **拒**（结构化码 + 留痕）。
#   · 空（无会话语境：CLI / cron / 单测 / 直接调方法）⇒ `unknown` ⇒ **放行 + 留痕**
#     （同 v4.15 的 unknown 方向：不挡本体、也不挡「无回合边界」那条腿，但**必须被看见**）。
#
# ⚠️ **必须保住另一条腿**：**无活适配器**（cron / kanban worker / CLI）时工具层第 ② 条腿
#   （`tools.py::_flute_declare`）**让本进程立即写出一次** —— 那条腿**根本走不到
#   `declare_closure()`**，本判据无从生效，也**不得**去挡它。判据形态因此是
#   「有活适配器（＝走到了这里）**且** 声明者不是 flute 回合 ⇒ 拒；无活适配器 ⇒ 照旧」。
DECLARATION_REQUIRES_FLUTE_TURN_CODE = "declaration_requires_flute_turn"
#: 声明者读不出平台时的留痕码（**放行**但必须被看见；绝不写成 flute）。
DECLARATION_ACTOR_UNKNOWN_CODE = "declaration_actor_unknown"
#: 声明留痕容量（有界 FIFO，同 CREATION_TRACE_MAX 一族）。
CLOSURE_DECISION_MAX = 200
#: 留痕里的 `decision` 取值（**全生命周期**：登记 / 覆盖 / 作废 / 被拒 都记）。
CLOSURE_DECISION_DECLARED = "declared"
CLOSURE_DECISION_SUPERSEDED = "superseded"
CLOSURE_DECISION_INVALIDATED = "invalidated"
CLOSURE_DECISION_REFUSED_ACTOR = "refused_not_flute_turn"
#: 「声明了但写不出去」的终止态 —— 必须 WARNING + 留痕（登记 / 覆盖是正常路径，只留痕）。
CLOSURE_LOSSY_DECISIONS = frozenset({
    CLOSURE_DECISION_INVALIDATED,
    CLOSURE_DECISION_REFUSED_ACTOR,
})


class DeclarationDecision(NamedTuple):
    """声明者归属判据的返回值：``(allowed, actor, reason_code, reason_detail)``。

    ``reason_code`` 非空但 ``allowed=True`` 只有一种情形：``unknown``（无会话语境 ⇒
    放行但必须留痕）。``actor`` 取 ``flute`` / ``unknown`` / 来源平台名（本体）。
    """

    allowed: bool
    actor: str
    reason_code: str
    reason_detail: str


def declaration_actor_decision() -> DeclarationDecision:
    """**声明者归属判据（唯一一处）**：这个回合有没有资格声明 flute 收尾。

    与 v4.15 `may_open_conversation` 同源同形：身份读会话寄存器 `HERMES_SESSION_PLATFORM`，
    **不是** `origin`；判不出时取「不挡本体 / 不挡无回合边界那条腿」的方向，但必须留痕。
    """
    actor = session_actor() or ACTOR_UNKNOWN
    if actor == ACTOR_PLATFORM_FLUTE:
        return DeclarationDecision(True, actor, "", "")
    if actor == ACTOR_UNKNOWN:
        return DeclarationDecision(
            True, ACTOR_UNKNOWN, DECLARATION_ACTOR_UNKNOWN_CODE,
            "无会话语境（会话寄存器为空）⇒ **按放行处理**（不挡无回合边界的那条腿："
            "cron / kanban worker / CLI 的声明即写出），但如实记为 unknown（**禁止写成 "
            "flute**）。一个声明里出现无法归因的声明者，最大嫌疑是寄存器漏绑 ⇒ 一次性告警。",
        )
    return DeclarationDecision(
        False, actor, DECLARATION_REQUIRES_FLUTE_TURN_CODE,
        f"声明者所在会话的平台是 `{actor}`（**不是 flute**）⇒ 本回合的回合末投递腿走 "
        f"`{actor}`，在这里声明的 flute 收尾**没有任何回合边界会来写它**"
        "（＝ 2026-10-07 那次 720 字交付静默未落地的根因）。",
    )


def declaration_session_identity() -> Dict[str, str]:
    """声明者会话的留痕身份（**只读**）：platform / session_id / chat_id（读不到 ⇒ 空串）。

    用途只有一个：让「**谁**声明的」在日志与留痕里可查 —— 旧日志两条都不带会话标识，
    事后只能靠 `agent.log` 的 session id 才钉得死（真机实证的排查代价）。
    """
    return {
        "platform": session_actor() or ACTOR_UNKNOWN,
        "session_id": _session_register("HERMES_SESSION_ID"),
        "chat_id": _session_register("HERMES_SESSION_CHAT_ID"),
    }


def declaration_refusal_error(actor: str) -> str:
    """「非 flute 回合声明 flute 收尾」的本地拒绝文本（有码、有判据、给正确姿势）。"""
    who = actor or ACTOR_UNKNOWN
    return (
        "❌ 收尾声明只能在 flute 回合宣布 · declaration requires a flute turn"
        f"（code: {DECLARATION_REQUIRES_FLUTE_TURN_CODE}）\n"
        "判据是【声明者所在会话的平台】，不是参数 —— 换 target、换 flute_type、换正文，"
        "结果都一样；**本条已被拒，重试不会再变**。\n"
        f"你这一回合的会话来源 platform={who}（不是 flute）⇒ 回合末的投递腿走 {who}，"
        "在这里声明的 flute 收尾**没有回合边界会来写它**：声明会被登记却永远写不出去，"
        "正文静默丢失。\n"
        "正确姿势：\n"
        "  · 本体会话（人类角度）⇒ 回合末文本**就是**回答，不需要声明 flute 收尾；\n"
        "  · 要对外发 flute 收尾 ⇒ 由 **flute 回合**（A2A 入站唤醒的那一轮）在自己的"
        "回合里 declare（同一 target / flute_type / 正文）；\n"
        "  · 无回合边界（cron / kanban worker / CLI）⇒ 声明即写出一次，本判据不管那条腿。"
    )


def declaration_refusal_payload(actor: str = "") -> Dict[str, Any]:
    """工具层／适配器回给模型的拒绝载荷（结构化，**与 `creation_refusal_payload` 并列**）。"""
    return {
        "state": "rejected",
        "code": DECLARATION_REQUIRES_FLUTE_TURN_CODE,
        "error": declaration_refusal_error(actor or session_actor()),
        "actor": actor or (session_actor() or ACTOR_UNKNOWN),
        "declaring_session": declaration_session_identity(),
        "retry_will_not_help": True,
        "correct_posture": {
            "by": "flute_turn",
            "routes": [CLOSURE_ACTION, ASK_TYPE],
            "note": (
                "收尾声明只在 **flute 回合**宣布（那里才有回合末投递腿去消费它）；"
                "本体会话的回合末文本自会投递，不需要声明。"
            ),
        },
    }


# ══════════════════════════════════════════════════════════════════════
#  v4.13 · 会话状态对齐：读回执三条腿 + 本地清账 + 重连失效
# ══════════════════════════════════════════════════════════════════════
# 事故（2026-10-05 22:28:31，已实证）：
#   回合内已用 `flute_send` **显式**发出 `answer`（`flute_messages#4516`，已送达、
#   会话已闭合），**8 秒后**框架的回合末回投又发了同一会话的 `answer` ⇒ 服务端拒
#   （`last=answer，终态`）⇒ 主腿 + 兜底腿双败 ⇒ **1033 字丢失**（只留在 errors.log）。
#
# 判据：**「这条会话现在什么状态」的唯一真源是服务端**；客户端在任何时刻都必须与它
#   一致，从而不再发出服务端**必然拒绝**的消息。服务端早已把权威状态随消息带上
#   （会话回执 `{conversation_id, last_type, allowed_types[], closed, closed_type,
#   feedback_remaining}`，见 `conversation_receipt()`），而客户端**一次都没读过**
#   （`grep '"conversation"' adapter.py` → 0 命中）—— 出站成功后用「自己发出的类型」
#   推断本地状态，入站帧只取 id/sender/type/conversation_id。缺陷在**客户端**。
#
# 四件事（A/B/C/D）：
#   A · 真源声明：本地三张表（`_conv_state` / `_open_conversations` /
#       `_last_inbound_type*`）**降级为缓存** —— 只允许被**回执**写入，不再由
#       「自己发出的类型」推断写入。回执在手就照它覆盖；回执缺失（服务端
#       `FLUTE_TERMINAL_GATE=off` / 老服务端）才退回本地兜底（缓存）。
#   B · 三条写入腿（全用回执既有字段）：① 出站 2xx 的 `response["conversation"]`
#       ② 出站 4xx 拒绝正文里的 `conversation` / `allowed_types` / `code`
#       ③ 入站帧的 `msg["conversation"]`（握手 `protocol_status` 亦带则同样回写）。
#   C · **本地清账**（本段重点）：成功发出闭合型答复（`_CONV_CLOSING_TYPES`）⇒
#       本地该会话**立刻**标为「已闭合 / 不欠」；回投闸最前面加一条
#       「本会话已闭合 ⇒ 不发」，且**在它任何类型推断之前**生效。
#       理由：回执只有在「发出去之后」才有，而回合末回投发生在**同一回合的稍后**
#       （8 秒级）—— 必须有本地即时标记才能同回合生效；服务端没带回执时它也是唯一判据。
#   D · 重连失效：WS 重连后本地会话状态表视为 **stale**（清空），不再用陈旧状态裁决；
#       「状态未知 ⇒ 不本地裁决、交服务端」这条安全阀**保留**。作废与跳过**都留痕**。
#
# 只改客户端：服务端一行未动、未加接口、未加推送。
# 回执缺失时必须能活（D 与 B 的兜底同源：认不出/读不到 ⇒ 不发明状态）。

# ══════════════════════════════════════════════════════════════════════
#  v1.5 · 分身「已交本体」后不得自动回投（回声同源 · 出站抑制闸）
# ══════════════════════════════════════════════════════════════════════
# 判据（用户原话）：分身既然已经判断这件事要交给本体，它就**不应该再发一条消息给
# 对端** —— 它的动作是「搬运 + 唤醒」，不是「应答」。过程回执（"我交给本体了"）对
# 人类有意义（人类要向另一个人交代），对智能体没有意义（对端处理速度比人类快得多，
# 不需要被告知）。
#
# 性质：**回声（echo）问题的同源变体** —— 机制上「收到消息必然反应」，不能靠模型
# 自觉。回声是用**消息强制绑定组关系**解决的；本闸用同一形状：**把出站强制绑定到
# 「它的入站欠账」，再由框架判定这条欠账是否还在分身身上**（中继一成功，欠账归本体）。
#
# 抑制范围（写死）：**只治理自动回投**（出站类型由入站**继承**而来那条路）。显式声明
# `flute_type` 的出站按既有纪律**不拦**（"有人有意要发"）—— 恰好保住本体的合法 deliver。
#
# ⚠️ 安全条件（命门，反着来就是回到刚修的 bug）：**只有中继成功才抑制**。
#   · `disposition == relayed` 且 `wake_accepted == 1` ⇒ 抑制（本体已接管）；
#   · `disposition == no_owner_anchor` / `wake_failed` ⇒ **绝不抑制**，分身照发 ——
#     那两种情形本体根本没被叫醒，分身是这条 request 唯一的活路，抑制 = 静默丢失。
OWNER_TAKEOVER_SKIP_REASON = "owner_took_over_no_auto_return"

# 对端组标记 TTL（秒）。中继**成功**时给 `(本端 agent, 对端 agent)` 组打标记；窗口内
# 同组的**自动回投**被抑制。取值依据（线上实测）：4503 的自动回投发生在中继成功之后
# ~358.8s（`gateway.log` `04:08:50 … 358.8s`），中继一跳本身 ≈594s，模型回合可能更久。
# TTL 必须覆盖「中继完成 → 分身那轮真把 chat 投出去」的整个窗口（太短会漏拦），又不宜
# 过长（太长可能误伤同组后续正常往来）。1800s = 实测值的 5 倍余量。
# 误伤面已被两处既有纪律兜住：显式 `flute_type` 不拦、终态入站的自动回投本来就不发。
OWNER_TAKEOVER_TTL_SECONDS = 1800.0
# 对端组标记表上限（键数由**对端数**决定，不能无界；LRU 淘汰最久没动的组）。
OWNER_TAKEOVER_MAX = 200

# ── v4.10 D2 · 入站**时刻**索引上限 ─────────────────────────────────────
# 为什么要有界：这张表由**每一条**入站喂养（键是会话号，而会话号由对端给）——
# 无界就等于把「对端发起的会话数」当成本进程的内存上限用。
# 淘汰策略：LRU（最近记过时刻的会话留下，最久没动的先出）。
INBOUND_TS_MAX = 500

# 未处理队列上限（内存态，FIFO 淘汰最旧；绝不静默丢弃，但也不无限增长）
UNHANDLED_INBOUND_MAX = 200

# ── 「内容可达」被动注入腿上限（answer/chat 等 context-only 入站）──────────
# 与 `_unhandled_inbound` 同族：有界 FIFO（绝不静默丢弃，也不无限增长）。
# 队列喂的是**入站原文**，因此条数上限之外还要有**单条正文上限** ——
# 防止一条超长正文顶爆下一轮的上下文预算（超出截断 + 标注省略字数）。
CONTEXT_ONLY_INBOUND_MAX = UNHANDLED_INBOUND_MAX
CONTEXT_ONLY_CONTENT_LIMIT = 2000

# 未处理原因 → 人类可读说明（用于日志与可见通知）
_UNHANDLED_REASONS = {
    "unknown_type": "适配器不认识该类型（服务端可能已扩展协议 → 适配器旧了）",
    "not_routable": "该类型在本版未启用入站路由（chat/answer 属设计上的终态，仅留痕）",
}

# ══════════════════════════════════════════════════════════════════════
#  v4.11 · 入站投递台账（持久 · 可排查）
# ══════════════════════════════════════════════════════════════════════
# 判据：**「这条入站消息后来怎么了」必须是一个跨进程可查的事实。**
#
# 背景（同一结构性缺陷三次复发，别重复调查）：入站闸门按 `_ROUTING_TYPES` 判路由，
# 不在集合里的类型只走 `_report_unhandled_inbound()` —— 落一行日志 + 进**进程内**
# deque。进程内意味着：网关一重启，队列清零、去重表清零 ⇒ 同一条告警再响一次，
# 且没有任何地方能回答「那条被判 not_routable 的消息，正文是什么、后来补投没有」。
# 实测：2026-10-03 21:48 的 id=4501（`request`）在 agent.log 里只留了一行 WARNING。
#
# 台账 = **每一条入站帧一行**，终态 `disposition` 取下面六个之一：
#   dispatched      —— 已派发事件进 Agent 上下文（wake_accepted 记网关是否真的接住了）
#   context_only    —— 无需回话但**内容已可达**（被动注入腿进上下文 + 飞书可见）；
#                      设计终态（answer 已闭合 / chat 为 FYI），**不派发事件、零出站**
#   relayed         —— 分身已转述并唤醒本体（中继腿）
#   not_routable    —— **未进 Agent 上下文**且未知类型（适配器旧了 / 事件建不出来）；
#                      context_only 的类型**不在此列**（它们内容可达，不再谎报 not_routable）
#   no_owner_anchor —— 中继时本 profile 没有本体锚点（FEISHU_HOME_CHANNEL 未配）
#   wake_failed     —— 中继唤醒未被网关接受（WakeNotAccepted）
#
# 落点（硬约束，别改）：**适配器侧、profile 作用域的独立 SQLite**。
#   · 绝不写进牧笛共享库（`FLUTE_DB` / `~/.shepherd-flute/data/flute.db`）—— 那是
#     跨体系共享库，写它会污染他人台账（本适配器对它的既有纪律就是**只读**）。
#   · 与 `channel_directory.json` / `flute_bypass_state.json` 同一个 profile home
#     （本适配器已经在那里写东西，不新造目录、不猜路径）。
# 三条纪律（与 v4.10 状态落盘同族）：
#   · **有界**       —— 行数上限 + 保留窗口（超出淘汰最旧）
#   · **fail-silent** —— 台账读写失败一律当空/跳过，绝不反噬收发主链路
#   · **msg_id 幂等** —— `msg_id` 是唯一键（`INSERT OR IGNORE`）：重启后同一帧重投
#                       不会把已写下的终态冲掉，也不会多出一行
INBOUND_LEDGER_FILENAME = "flute_inbound_delivery.db"
INBOUND_LEDGER_TABLE = "flute_inbound_delivery"
INBOUND_LEDGER_VERSION = 1                    # 结构版本（写进 PRAGMA user_version）
INBOUND_LEDGER_MAX_ROWS = 5000                # 行数上限（超出淘汰最旧）
INBOUND_LEDGER_TTL_SECONDS = 7 * 24 * 3600.0  # 保留窗口（超过则清理）
INBOUND_LEDGER_PRUNE_EVERY = 200              # 清理节流：每 N 次写入才扫一次
INBOUND_LEDGER_TIMEOUT = 3.0                  # 库锁等待（与共享者让路，不阻塞收发）

DISPOSITION_DISPATCHED = "dispatched"
# 无需回话（设计终态）但**内容可达**：不派发事件、零出站，但只落一行 DEBUG 不算「可达」——
# 原文进被动注入腿（下一轮上下文）+ 飞书可见。语义与 not_routable（未进上下文）**严格区分**。
DISPOSITION_CONTEXT_ONLY = "context_only"
DISPOSITION_RELAYED = "relayed"
DISPOSITION_NOT_ROUTABLE = "not_routable"
DISPOSITION_NO_OWNER_ANCHOR = "no_owner_anchor"
DISPOSITION_WAKE_FAILED = "wake_failed"
# v4.14 提问-作答原语：本条入站 `reply` 交还给了**正在等它的那个回合**（答案作为工具结果，
# 同一回合继续）⇒ 内容确实进了 Agent 上下文，只是**不派发新回合**。与 `dispatched` 同阶
# （都是「内容已可达」），对同一条 msg_id 二者互斥。
DISPOSITION_ASK_RESUMED = "ask_resumed"
INBOUND_DISPOSITIONS = frozenset({
    DISPOSITION_DISPATCHED, DISPOSITION_CONTEXT_ONLY, DISPOSITION_RELAYED,
    DISPOSITION_NOT_ROUTABLE, DISPOSITION_NO_OWNER_ANCHOR, DISPOSITION_WAKE_FAILED,
    DISPOSITION_ASK_RESUMED,
})

# 终态的**推进次序**（越大越晚）：`dispatched` / `context_only` 在 `not_routable` 之后，
# 中继的三态（relayed / no_owner_anchor / wake_failed）在二者之后。
# 判据：**终态只许前进，不许倒退。** 为什么必须有这条：去重表是**进程内**的
# （重启即丢）⇒ 服务端重投同一帧是正常现象；若回填/重投能把 `relayed` 冲回
# `dispatched`，台账就会重新答不出「这条到底传给本体没有」——那正是要消灭的盲区。
# `context_only` 与 `dispatched` 同阶（都是「内容已可达」，只是是否需要回话不同）：
# 对同一条 msg_id 二者互斥（answer/chat 永不派发事件），同阶不会互相冲刷。
DISPOSITION_RANK = {
    "": 0,
    DISPOSITION_NOT_ROUTABLE: 1,
    DISPOSITION_DISPATCHED: 2,
    DISPOSITION_CONTEXT_ONLY: 2,
    DISPOSITION_ASK_RESUMED: 2,
    DISPOSITION_RELAYED: 3,
    DISPOSITION_NO_OWNER_ANCHOR: 3,
    DISPOSITION_WAKE_FAILED: 3,
}


def _disposition_rank_sql(column: str) -> str:
    """`DISPOSITION_RANK` 的 SQL 形式（UPSERT 的 CASE 守卫要用它）。"""
    whens = " ".join(
        f"WHEN '{name}' THEN {rank}" for name, rank in DISPOSITION_RANK.items() if name
    )
    return f"CASE {column} {whens} ELSE 0 END"

# ══════════════════════════════════════════════════════════════════════
#  v1.3 C3（甲-b）· 分身 → 本体 中继腿（机械保证 · 零新工具）
# ══════════════════════════════════════════════════════════════════════
# 判据：**「响」≠「到」。** 入站 `request` 进了本分身的上下文，只证明**分身**听到了；
# 需求能不能到**本体**（有决策权的那一个），过去完全取决于模型是否自觉转述 ——
# 而 2026-10-03 的故障正是「需求静默消失」。所以中继必须**机械可保证**：
#   · 适配器在路由之后**自动**中继（不新增工具面，不把可靠性押在模型合规上）
#   · 唤醒走 `gateway.wake.deliver_wake()`（平台无关原语），落点是本体的**人类会话**
#     （飞书 DM / `FEISHU_HOME_CHANNEL`）—— 分身不新造入口，借用本体已有入口叫醒它
#   · 中继是**搬运**不是**决策**：转述原文即可，是否推进/新建 Story 由本体判断
#
# 触发范围：**入站 `request` 全量，不做分诊**（项目维护者拍板）—— 任何「只对某些 request
# 中继」的破坏性修改都会让后续问题无法归因。
OWNER_RELAY_TYPES = frozenset({"request"})
# 本体人类入口所在平台（配置真源：`FEISHU_HOME_CHANNEL`，见 `self._feishu_chat_id`）。
OWNER_RELAY_PLATFORM = "feishu"
# `WakeNotAccepted`（网关没受理这一跳）的**有界**重试：只在「没受理」时重试 ——
# 受理了就已经跑了一轮（每跳 ≈ 28 次 API / ~594 秒），绝不重试已开始的轮次。
OWNER_RELAY_WAKE_ATTEMPTS = 3
OWNER_RELAY_WAKE_BACKOFF = (0.5, 2.0)
# 中继阶段的终态（= 这条 request 在中继腿上有结论了）。**入口幂等守卫**用：
# 服务端重投 / 进程内去重表重启即丢 ⇒ 同一帧可能再走一遍中继；已落在这三态上就跳过，
# 既不重复唤醒本体（重复唤醒 = 重复跑一轮），也不允许横向冲掉别的中继结论。
OWNER_RELAY_TERMINALS = frozenset({
    DISPOSITION_RELAYED, DISPOSITION_NO_OWNER_ANCHOR, DISPOSITION_WAKE_FAILED,
})

_INBOUND_LEDGER_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS {INBOUND_LEDGER_TABLE} (
    msg_id          TEXT PRIMARY KEY,
    conversation_id TEXT DEFAULT '',
    sender          TEXT DEFAULT '',
    to_name         TEXT DEFAULT '',
    msg_type        TEXT DEFAULT '',
    received_at     REAL DEFAULT 0,
    disposition     TEXT DEFAULT '',
    relay_at        REAL,
    relay_target    TEXT DEFAULT '',
    wake_accepted   INTEGER,
    detail          TEXT DEFAULT '',
    updated_at      REAL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_{INBOUND_LEDGER_TABLE}_received_at
    ON {INBOUND_LEDGER_TABLE} (received_at);
CREATE INDEX IF NOT EXISTS idx_{INBOUND_LEDGER_TABLE}_disposition
    ON {INBOUND_LEDGER_TABLE} (disposition);
"""

# ══════════════════════════════════════════════════════════════════════
#  v4.9 · 旁路可见（发送台账 + 署名对账 + 告警）
# ══════════════════════════════════════════════════════════════════════
# 判据：**「不发」要留痕（v4.3 / v4.7 已经做到），「绕开适配器发了」更必须留痕。**
#
# 线上盲区（背景，别重复调查）：agent 可以经 shell 直接跑 `flute` CLI（token 就在本 profile
# 的 config.yaml 里、可读）—— 这条腿**完全绕过适配器**，代价三重：
#   · 无桥接 —— 人类在飞书看不到这条消息
#   · 无闸   —— 绕过终态 / 契约 / 会话状态机（v4.7/v4.8 三闸全在适配器内）
#   · 无日志 —— 库里只剩一条署名记录，事后靠人工翻库才发现
# 台账（D1）= 「经本适配器成功发出」的本地事实；对账（D2）= 台账 vs 库里 `sender = 自己`
# 的**差集** —— 差集里的每一条都是**没走适配器**发出去的。差集 ⇒ 人类可见告警。
#
# 为什么台账只记「成功发送」：跳过（过程叙述 / 自动回投被拦）不是发送，各有自己的留痕
# 队列（get_skipped_*）。把跳过当发送记进来，对账就会把**真旁路**误判成已记账。
#
# 为什么 leg 要分 `http|ws`（正常腿）与 `cli_fallback`（内部自举腿）：两者都是「经适配器
# 发出」，但对账/追责时要能分清「走的是不是我们自己的出站路径」—— CLI 兜底腿是适配器
# **自己**调 CLI（服务端声明了本地不认识的类型时），它带适配器的闸与桥接，与 agent 手敲
# CLI 的旁路截然不同。今天出站业务消息一律走 HTTP POST，`ws` 预留给未来直连 WS 的出站腿。
SEND_LEDGER_MAX = 500            # 台账容量上限（FIFO 淘汰最旧）
SEND_LEDGER_TTL = 24 * 3600.0    # 台账 TTL：超过一天的行走不进对账（差集只看近期）
SEND_LEDGER_SWEEP_EVERY = 50     # 清理节流：每 N 次写入才扫一次 TTL（不逐条扫）

SEND_LEG_HTTP = "http"           # 正常腿：HTTP POST 到牧笛 API
SEND_LEG_WS = "ws"               # 保留：直连 WS 出站（今天没有这条腿）
SEND_LEG_CLI_FALLBACK = "cli_fallback"   # 内部自举腿：适配器自己调 CLI（见 _send_via_fallback_cli）

# 对账参数
BYPASS_SENDS_MAX = 200                   # 旁路快照队列上限（只读可查，FIFO）
BYPASS_ALERTED_MAX = 500                 # 已告警消息 id 水位（去重的第二道保险）
BYPASS_LOOKBACK_SECONDS = 24 * 3600.0    # 首轮回看窗口：第一次对账不翻全库历史
BYPASS_GRACE_SECONDS = 10.0              # 宽限：比这更新的行留给下一轮（避开在途发送的竞态）
BYPASS_RECONCILE_MIN_INTERVAL = 60.0     # 对账节流：两次对账最短间隔
BYPASS_MATCH_WINDOW_SECONDS = 300.0      # 兜底腿没拿到 message_id 时，按「同对端+同类型+近时刻」认领
BYPASS_ALERT_TYPE = "bypass_alert"       # 告警类型（飞书 bridge 的标签键）
BYPASS_SUMMARY_LIMIT = 60                # 快照里的内容预览长度

# ── v4.10 · 旁路可见（三）：状态落盘（修「重启误报」）───────────────────
# 判据：**台账 / 游标 / 已告警水位是「跨进程的事实」，不能随进程退出蒸发。**
# 为什么：这三样原先全是**进程内状态**（见 __init__ 的 v4.9 段）⇒ 每次网关重启后
#   ① 台账 = 空  ② 游标 = 0  ③ 已告警水位 = 空
# 于是库里「sender = 自己」且落在 24h 回看窗内的**历史消息**（其实全是经适配器
# 正常发出的）找不到台账记录、又被游标=0 从头回看一遍 ⇒ **每次重启必刷一批假警报**。
# 网关重启很频繁 —— 而这直接毁掉告警的可信度（**误报比漏报更伤**）。
# 落盘位置：与既有 `channel_directory.json` **同目录**（同一个 profile home ——
# 本适配器已经在那里写东西，不新造目录、不猜路径；见 _sync_agent_directory）。
# 三条纪律：
#   · **有界**   —— 沿用 SEND_LEDGER_MAX / BYPASS_ALERTED_MAX（deque 自带 maxlen）
#   · **fail-silent** —— 读写失败一律当空/跳过，绝不反噬收发主链路
#   · **损坏即当空** —— 半截 / 非 JSON / 版本不符 / 换了库 ⇒ 一律不复用
BYPASS_STATE_FILENAME = "flute_bypass_state.json"
BYPASS_STATE_VERSION = 1
BYPASS_STATE_TMP_SUFFIX = ".tmp"      # 原子替换用：半截文件永远不会被当成状态读

# ── v1.2 协议协商 · 失配显式化 ──────────────────────────────────────
# 设计要点（本段自述）：
#   · 检测：适配器连上后由服务端首帧 hello 声明能力，适配器回 hello_ack
#   · 上报：服务端回算差集并回 protocol_status ⇒ 适配器据此定级 L0–L3
#   · 自愈：老路径可用则降级续跑；不可用则走兜底通道（见 _send_via_fallback_cli）
# 服务端契约接口：
#   （首帧 hello → 回 hello_ack → 服务端回算差集 protocol_status；/api/v1/diagnose）
#
# 一条判据贯穿全文：**能报错的降级续跑；不能报错的硬失败。**
# 一条铁律：**出站类型不匹配绝不静默降级** —— 宁可变「响」，不可变「哑」。
#   （本次故障的代价不是丢了一条消息，而是「排查了半天才发现是适配器没改」。）
ADAPTER_NAME = "hermes"
# 适配器版本：人类可读标签（判定一律看服务端回算的差集，不看版本号）
# 1.4.0 = 契约驱动自描述：类型/状态机/别名/上限由 `hello` 派生，工具面随之刷新
# 1.5.0 = 授权卡片：审批提示出站（`POST …/approvals`）+ 决策控帧入站（`resolve_gateway_approval`）
# 1.6.0 = 原生目标解析：parser/validator 注册（`target_ref.py`）+ 路由判据抽成
#         `split_target` 与 parser 同源（`channel:` 前缀在发送入口剥掉）+ 安装备份移出插件扫描树
ADAPTER_VERSION = "1.6.0"
# 服务端真源里 hermes 适配器的最低支持版本（/diagnose 的 fix_options 同源）
ADAPTER_MIN_VERSION = "1.2.0"

# 适配器**能力声明**（不是消息类型集 —— 那是 `_FLUTE_TYPES`）。
# 两处读它，不各自维护一份：
#   · `hello_ack.capabilities` —— 加法键，服务端 `protocol_spec.normalize_hello_ack`
#     只挑它认识的 5 个键，多出来的键被忽略（老服务端天然兼容）
#   · `describe_contract()["capabilities"]` —— 本端只读自述（不加载技能也能问）
# 内核「走不走卡片路径」由基类模板方法 `supports_exec_approval_buttons()` 作答
# （`_send_exec_approval_prompt` 被覆盖 ⇒ True）；这里声明的是同一件事的对外标签。
ADAPTER_CAPABILITIES: Dict[str, bool] = {
    # v1.5：审批卡片（出站申请）+ `approval_result` 控帧（入站交回内核）
    "exec_approval": True,
}

# 适配器协议状态（四态 + 未握手）—— 取值全部来自服务端回算，适配器不自行发明
NEGOTIATED_OK = "OK"                 # L0：契约一致，不告警、零成本
NEGOTIATED_DEGRADED = "DEGRADED"     # L1：降级续跑，老路径可用，新能力精确报错
NEGOTIATED_MISMATCH = "MISMATCH"     # L2：硬失败（能跑但可能算错，比报错更危险）
NEGOTIATED_BROKEN = "BROKEN"         # L3：强制走兜底通道
NEGOTIATED_UNKNOWN = "UNNEGOTIATED"  # 未握手（老服务端 / 老客户端）：按旧行为，不得报错

# 服务端 status → 适配器状态（**证据优先于标签**：先看 status，再看 change_class）
_NEG_STATUS_TO_STATE = {
    "ok": NEGOTIATED_OK,
    "adapter_stale": NEGOTIATED_DEGRADED,
    "server_stale": NEGOTIATED_DEGRADED,
    "breaking": NEGOTIATED_MISMATCH,
    "unnegotiated": NEGOTIATED_UNKNOWN,
}
# 服务端 change_class → 适配器状态（status 缺失时的兜底；L3 区分于 L2）
_NEG_CLASS_TO_STATE = {
    "L0": NEGOTIATED_OK,
    "L1": NEGOTIATED_DEGRADED,
    "L2": NEGOTIATED_MISMATCH,
    "L3": NEGOTIATED_BROKEN,
}

# 兜底通道（自举）：适配器本地不认识服务端新类型时，用 CLI 直发 —— CLI 的类型集
# 取自服务端真源，不需要适配器先知道这个类型。CLI 可执行文件的路径必须由本 profile 的
# FLUTE_CLI 显式配置；未配置 ⇒ 不启用兜底通道（宁可「精确报错」，也不猜一个路径）。
FLUTE_CLI_DEFAULT = ""
FLUTE_CLI_TIMEOUT = 12.0


def _json_types(types) -> str:
    """类型集合的稳定 JSON 形态（排序 + 不转义），用于错误文案与告警文案。"""
    return json.dumps(sorted(types), ensure_ascii=False)


# ══════════════════════════════════════════════════════════════════════
#  v4.14 · 提问-作答：框架原语（挂起 / 恢复 / 预算 / 留痕）
# ══════════════════════════════════════════════════════════════════════
# 协议真源：牧笛仓库 `docs/protocol.md` §6.4「提问-作答：框架原语，不是一条消息」；
# 适配器侧实现约定：`shepherd-flow/docs/design/flute-adapter.md` §3.5。
#
# 一句话：**`feedback` 发出即挂起、`reply` 到达即恢复同一回合、等待有预算并到点降级。**
# 与人类渠道既有的提问机制（渲染选项 → 阻塞 → 恢复同一回合 → 超时语义）**同构** ——
# 因此复用本仓既有机制（`tools/clarify_gateway` 的阻塞形状 + `human_wait_window` 的死线
# 排除），不新造：登记表在 `plugins/platforms/flute/ask_gateway.py`（进程级、有界）。
#
# 四件事（对应 design §3.5 的四步）：
#   ① **发起** —— 工具面把提问以 `feedback` 发出（受契约 `feedback_limit` 约束；超限时
#      既有状态机闸照旧教学式拒绝，本段**不新增**一条上限判据）。
#   ② **挂起** —— 发出前先登记待答，然后 agent 线程阻塞在 `threading.Event` 上
#      （网关事件循环照常收帧 ⇒ 无死锁；等待被 `human_wait_window` 从工具批次死线里排除）。
#   ③ **恢复** —— 入站 `reply` 命中**待答登记** ⇒ 解铃、答案作为**工具结果**返回，
#      **同一回合**继续；该帧**不派发新回合**（「对端不因非收尾消息被唤醒」是不变量）。
#      ⚠️ 不命中登记（没有人在等）⇒ 照旧路由 —— 旧行为逐字不变。
#   ④ **降级** —— 预算（默认 600s，夹取上限 720s，可配）到点 ⇒ 返回超时结果、回合继续，
#      模型可改判（含以 `declare` 收尾并说明未获答复）。🚫 **不得无限挂起**。
#
# 留痕（可查可数）：**发起 / 恢复 / 超时**（+ 未获答复 / 未发出两类终局）落**持久台账**
# （本 profile home 下的独立 SQLite，三条纪律同入站台账：有界 / fail-silent / 幂等）。
# 判据：**「我问了、答了、还是没等到」必须是跨进程可查的事实**，不能只活在进程内 deque 里。
ASK_TYPE = "feedback"          # 提问型：框架把它当「提问」发（发出即挂起）
ASK_ANSWER_TYPE = "reply"      # 作答型：到达即恢复同一回合
ASK_LEDGER_FILENAME = "flute_ask_ledger.db"
ASK_LEDGER_TABLE = "flute_ask_ledger"
ASK_LEDGER_VERSION = 1
ASK_LEDGER_MAX_ROWS = 2000
ASK_LEDGER_TTL_SECONDS = 30 * 24 * 3600.0
ASK_LEDGER_PRUNE_EVERY = 100
ASK_LEDGER_TIMEOUT = 3.0

# 终局词汇（**只前进**，同入站台账的 DISPOSITION_RANK 纪律）：
#   pending     —— 已发起、尚未了结（进程若死在等待中，这一行就是「问了没答案」的证据）
#   answered    —— 恢复（收到对端 `reply`）
#   timeout     —— 预算到点（降级）
#   unanswered  —— 问题发出去了，但等待被中断 / 取消（/stop、网关断连）⇒ 未获答复
#   failed      —— 问题**没出去**（发送失败 / 被本地闸拦下）⇒ 等待毫无意义
ASK_OUTCOME_PENDING = "pending"
ASK_OUTCOME_ANSWERED = "answered"
ASK_OUTCOME_TIMEOUT = "timeout"
ASK_OUTCOME_UNANSWERED = "unanswered"
ASK_OUTCOME_FAILED = "failed"
ASK_OUTCOME_RANK = {
    "": 0,
    ASK_OUTCOME_PENDING: 1,
    # 未获答复（等待被中断 / 取消）与未发出同档：二者互斥 —— 问题没出去就没有人在等。
    ASK_OUTCOME_UNANSWERED: 2,
    ASK_OUTCOME_FAILED: 2,
    # 两个真正的终局：`timeout`（到点降级）与 `answered`（恢复）。同一条提问上互斥。
    ASK_OUTCOME_TIMEOUT: 3,
    ASK_OUTCOME_ANSWERED: 4,
}

_ASK_LEDGER_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS {ASK_LEDGER_TABLE} (
    ask_id          TEXT PRIMARY KEY,
    turn            TEXT DEFAULT '',
    agent_id        TEXT DEFAULT '',
    peer            TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    question_msg_id TEXT DEFAULT '',
    question_chars  INTEGER DEFAULT 0,
    budget_s        REAL DEFAULT 0,
    asked_at        REAL DEFAULT 0,
    resolved_at     REAL,
    waited_s        REAL,
    outcome         TEXT DEFAULT '{ASK_OUTCOME_PENDING}',
    answer_msg_id   TEXT DEFAULT '',
    answer_chars    INTEGER DEFAULT 0,
    detail          TEXT DEFAULT '',
    updated_at      REAL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_{ASK_LEDGER_TABLE}_asked_at
    ON {ASK_LEDGER_TABLE} (asked_at);
CREATE INDEX IF NOT EXISTS idx_{ASK_LEDGER_TABLE}_outcome
    ON {ASK_LEDGER_TABLE} (outcome);
"""


def _ask_outcome_rank_sql(column: str) -> str:
    """`ASK_OUTCOME_RANK` 的 SQL 形式（UPSERT 的 CASE 守卫要用它）。"""
    whens = " ".join(
        f"WHEN '{name}' THEN {rank}" for name, rank in ASK_OUTCOME_RANK.items() if name
    )
    return f"CASE {column} {whens} ELSE 0 END"


def looks_like_conversation_id(value: Any) -> bool:
    """是不是服务端会话号（`conv-…`）—— **会话号形状的唯一判据**（实例方法也走它）。

    认不出 ⇒ 不设会话维度、不出站挂会话号 —— 退回旧行为，绝不发明会话。
    """
    return isinstance(value, str) and value.startswith(_CONV_ID_PREFIXES)


# ── Defaults ──────────────────────────────────────
DEFAULT_CHANNELS = ["bug-reports", "task-queue", "general"]
DEFAULT_ENDPOINT = "http://localhost:8765"
HTTP_TIMEOUT = 10.0

# ── v1.5 · 审批卡片（授权对象）────────────────────────────────────────
# 服务端形状上限（`approvals.py` 落库前同一组数）：标题 120 / 正文 2000 /
# 按钮 4 个 / 文案 40 字。这里**先按它裁剪**——超限服务端会 400，卡片发不出去。
APPROVAL_RESULT_FRAME_TYPE = "approval_result"
APPROVAL_STATUS_EXPIRED = "expired"
APPROVAL_TITLE_MAX = 120
APPROVAL_BODY_MAX = 2000
APPROVAL_LABEL_MAX = 40
APPROVAL_ACTIONS_MAX = 4
# 内核认识的四个决策值（`tools.approval.resolve_gateway_approval` 的 vocabulary）。
APPROVAL_CHOICES = ("once", "session", "always", "deny")
# 设计文档 §11.3 的示例用的是 `allow_once` 这种写法：控帧里出现时按语义翻译成内核词。
APPROVAL_CHOICE_ALIASES = {
    "allow_once": "once",
    "approve_once": "once",
    "allow_session": "session",
    "approve_session": "session",
    "allow_always": "always",
    "approve_always": "always",
    "denied": "deny",
    "reject": "deny",
    "rejected": "deny",
    "cancel": "deny",
    "abort": "deny",
    "no": "deny",
}
# fail-closed：超时 / 认不出的取值一律按拒绝交回内核（超时 ≠ 放行）。
APPROVAL_FALLBACK_CHOICE = "deny"
# 出站超时（秒）：网关给卡片发送 15s 预算，这里留足余量，超时即判失败走纯文本兜底。
APPROVAL_SEND_TIMEOUT = 5.0
# approval_id → 等待中的回合 的对应表上限（LRU：最久没被控帧认领的先淘汰）。
# 无界不行：键由服务端给，而每张卡片都会占一行；控件帧丢了（内核重启）那行就再也不会被认领。
APPROVAL_MAP_MAX = 64


# ── Plugin registration ───────────────────────────

def check_requirements() -> bool:
    """Check if aiohttp is installed (required for Flute adapter)."""
    return aiohttp is not None


def validate_config(config: PlatformConfig) -> bool:
    """Validate the Flute platform config. Returns True if valid."""
    endpoint = str(config.extra.get("endpoint", DEFAULT_ENDPOINT))
    if not endpoint.startswith(("http://", "https://")):
        logger.warning("[flute] Invalid endpoint: %s", endpoint)
        return False
    return True




# ── Adapter ───────────────────────────────────────

class FluteAdapter(BasePlatformAdapter):
    """牧笛平台适配器 · Flute Post adapter for Hermes.

    Polls Flute channels via REST API and dispatches inbound messages
    to the Hermes agent loop.  Outbound messages are POSTed back to
    Flute channels.

    Since Flute is a local trusted service, this adapter trusts all
    inbound messages (self.enforces_own_access_policy = True).
    """

    # 本平台**没有**消息编辑能力（与 bluebubbles / signal / weixin / photon / wecom 同类：
    # 出站即一条消息，改不了）。上游用它门控「增量流式」——默认 True 会把牧笛当成
    # 可编辑平台，把 token 级 delta 与工具进度往总线上打。置 False ⇒ 只走 fallback 终稿。
    SUPPORTS_MESSAGE_EDITING = False

    # Flute messages come from a local trusted server — bypass gateway
    # user authorization checks.
    @property
    def enforces_own_access_policy(self) -> bool:
        return True

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform("flute"))

        self.endpoint: str = str(
            config.extra.get("endpoint", DEFAULT_ENDPOINT)
        ).rstrip("/")
        self.channels: List[str] = list(
            config.extra.get("channels", DEFAULT_CHANNELS)
        )
        self.agent_id: str = str(
            config.extra.get("agent_id", "hermes:unknown")
        )
        # ── 牧笛 v5.0 身份（可选）──────────────────────────────────
        # agent.json 存在时读 uid / agent_key：出站 HTTP 带 Bearer，日志用短 uid。
        # 传输键**仍是** agent_id —— 服务端按 token 归属建会话，换成 uid 会让
        # 会话参与方 / 归属校验找不到人（那是另一项改造，不在这里顺手做）。
        self.identity = load_identity()
        self.uid: str = self.identity.uid if self.identity else ""
        self._agent_key: str = self.identity.agent_key if self.identity else ""
        self._flute_token: str = ""  # set in connect()

        # Per-channel cursor: last seen message id
        self._last_msg_id: Dict[str, int] = {}
        # v4.1: Track last inbound A2A type for reply enforcement
        # query → answer, done → chat (no reply), task/feedback/reply → inherited
        self._last_inbound_type: str = "chat"
        # v4.1: Auto-inherit story_id from inbound task/feedback/reply/done
        # Maps sender → story_id so replies automatically carry context
        self._story_id_by_sender: Dict[str, str] = {}
        # v4.1: Auto-inherit conversation_id from inbound for reply continuity
        # Maps sender → conversation_id so replies stay in the same conversation
        self._conversation_id_by_sender: Dict[str, str] = {}
        # v2.1: Track origin from inbound → {sender: origin}
        # so replies auto-transmit the origin (return-to-origin closed loop).
        self._origin_by_sender: Dict[str, str] = {}
        # ── v4.7 按**会话**建索引：(sender, conversation_id) → 值 ──────────
        # 上面三张 `sender → 值` 映射保留为「会话未知时的兜底」；同一对端同时跑两个
        # 会话时它们必然互相覆盖（线上那次串线即此），因此**只作兜底**。
        # 出站带会话归属（metadata.conversation_id / 会话键带下来的 thread_id）时，
        # 一律只认下面这三张，杜绝「最后一条入站覆盖前一条」。
        self._story_id_by_conv: Dict[tuple, str] = {}
        self._origin_by_conv: Dict[tuple, str] = {}
        self._last_inbound_type_by_conv: Dict[tuple, str] = {}
        # ── v4.10 D2 · 入站**时刻**索引：(sender, conversation_id) → epoch ──
        # 与上一张**同键同源**（同一个 conv_key、同一个写入点，见 _dispatch_ws_message）
        # ⇒ 两者永不错位。为什么单独一张：上一张的值是**裸类型串**，算不出「短窗」；
        # 下一期的「发起闸」需要「本会话最近一条入站发生在何时」。有界 + LRU
        # （INBOUND_TS_MAX），见 _record_inbound_ts。
        self._inbound_ts_by_conv: OrderedDict[tuple, float] = OrderedDict()
        # ── v1.5 审批：approval_id → 等待中的回合（session_key / request_id / 会话号）──
        # 控帧 `{"type":"approval_result"}` 只带 approval_id，**不带**会话，所以「这张卡
        # 是替哪个回合发的」必须由发出时记下。有界 LRU：控帧丢了（内核重启）那行永远
        # 不会被认领，不能拿它当内存上限。见 _remember_approval / _handle_approval_result。
        self._approval_prompts: "OrderedDict[str, Dict[str, str]]" = OrderedDict()
        # ── v4.8 会话腿状态机状态：conversation_id → {last_type, feedback_count} ──
        # 与上面三张按会话索引的姊妹表同族（都由**入站事实**喂养、都随实例生命周期
        # 存在）；跨体系对话的状态机校验与闭合判据挂在这里，不挂 Story（Story 只在
        # Shepherd 体系内产生）。键与 `_last_inbound_type_by_conv` 同源 ⇒ 二者不会错位。
        self._conv_state: Dict[str, dict] = {}
        # ── v4.13 会话「已闭合」台账：conversation_id → {closed_type, ts, via} ──
        # 「本会话已闭合」= 终局事实（与服务端 `closed_at` / `closed_type` 持久化关闭痕
        # 同义）。两个来源，一张表（`via` 标明谁说的，便于排查）：
        #   · `send_2xx` ⇒ 本端**闭合型答复**刚落地（C：本地清账 —— 同回合即时生效，
        #     回执要等发出去才有，而回合末回投就发生在那之后 8 秒级）；
        #   · `receipt:*` ⇒ 服务端回执 `closed=true`（B 腿写回 —— 权威来源）。
        # 回投闸（`_auto_return_skip_reason`）读它：已闭合 ⇒ 不发（服务端必然拒绝）。
        # 与 `_conv_state` 同生命周期（实例级），同样随 WS 重连作废（D）。
        self._conv_closed: Dict[str, dict] = {}
        # ── v4.7 自动回投被拦：留痕队列 ──
        # 判据同 v4.3 过程叙述：「跳过 ≠ 变成'查不到为什么没发'」。
        #   _skipped_auto_return: 有界 FIFO，记录 目标 / 会话 / 类型 / 原因 / 预览 / 时间
        self._skipped_auto_return: deque = deque(maxlen=SKIPPED_NARRATION_MAX)
        # ── v4.6 收尾声明表（只声明不发送；框架在回合边界写出一次）──
        # 判据：「模型只声明，框架写一次」—— 声明先落在这里，回合末的投递腿
        # （`send_final_ledgered` → `send()`）按**会话**取它、写出、销账。
        # 有界 FIFO（DECLARATION_MAX）：由**对端发起的会话数**喂养，绝不无界增长；
        # 新入站（新回合）作废该会话未写出的声明（见 `_clear_closure_declarations`）。
        self._pending_closures: deque = deque(maxlen=DECLARATION_MAX)
        # ── v1.5 · 分身「已交本体」出站抑制闸的状态 ──
        #   _last_inbound_msg_id_by_conv: conv_key → 最近一条入站 msg_id。与
        #     `_last_inbound_type_by_conv` **同键、同源、同一写入点** ⇒ 二者永不错位；
        #     §L1 精确层靠它去台账核对「这条入站是否已被中继成功」（relayed +
        #     wake_accepted=1）。与 `_last_inbound_type_by_conv` 同族（同键 ⇒ 同生命周期）。
        #   _owner_took_over_peer: 对端组键 `(本端 agent, 对端 agent)` → 打标记的 epoch。
        #     中继**成功**时打、**失败**时清；带 TTL + LRU 有界。**与 conversation_id
        #     无关** ⇒「另开一个新会话」绕不过（组是同一个组，见 v1.5 段第 2 层）。
        #   _skipped_owner_takeover: 有界 FIFO 留痕（跳过 ≠ 静默，同 _skipped_auto_return）。
        self._last_inbound_msg_id_by_conv: Dict[tuple, Any] = {}
        self._owner_took_over_peer: "OrderedDict[tuple, float]" = OrderedDict()
        self._skipped_owner_takeover: deque = deque(maxlen=SKIPPED_NARRATION_MAX)
        # ── v4.15 创建权闸：留痕（双向：放行与拒绝都记）＋ 一次性告警去重 ──
        # 判据见 v4.15 常量段；留痕形状同 flow `story_owner_log`（谁、哪个会话、什么类型、
        # 判成什么、为什么）。有界 FIFO ⇒ 绝不无界增长；`unknown` 与 `refused` 都在这张表里
        # （`decision` 字段区分），**不静默降级**。
        self._creation_decisions: deque = deque(maxlen=CREATION_TRACE_MAX)
        self._alerted_creation: set = set()   # 同一原因只推一次，不刷屏
        # ── v4.16 · 收尾声明的留痕（登记 / 覆盖 / 作废 / 被拒 —— **全生命周期**）──
        # 判据见 v4.16 常量段。目标：**「声明了但没写出去」必须是有痕的失败，不能是静默**
        # （真机那次 720 字就是**无痕**丢失：台账没有、日志也没有会话标识）。
        # 有界 FIFO ⇒ 绝不无界增长；`get_closure_decisions()` 是机器可查的那一份。
        self._closure_decisions: deque = deque(maxlen=CLOSURE_DECISION_MAX)
        self._alerted_declaration: set = set()   # 同一原因只推一次（同 _alerted_creation）
        # v1.1 §5 (入站漏消息): inbound messages that can NOT be routed to the
        # Agent must never be dropped silently. Bounded FIFO record + dedup set
        # for the visible notice. 出站失败是「响」的，入站失败不能是「哑」的。
        self._unhandled_inbound: deque = deque(maxlen=UNHANDLED_INBOUND_MAX)
        self._unhandled_notified: set = set()
        # ── 轴二「内容可达」· 被动注入腿（answer/chat 等 context-only 入站）──
        # 判据：「无需回话」≠「无需知道」。answer/chat **不派发事件、
        # 零出站**（轴一不变），但**原文必须双可达**：
        #   _pending_context_content: 原文暂存（有界 FIFO），下一轮 `_build_message_event`
        #     经 `_pending_context_content_notice()` 注入（前缀 + 发送方 + 原文 + 「无需回话」）。
        #   _context_notified: 人类可见腿的去重（按 msg_id —— 每条正文不同，不能按类型去重）。
        self._pending_context_content: deque = deque(maxlen=CONTEXT_ONLY_INBOUND_MAX)
        self._context_notified: set = set()
        # ── v1.3 C3（甲-b）· 中继腿「未叫醒本体」的挂起队列 ──
        # `request` 已进本分身上下文、但中继腿没把本体叫起来（无本体锚点 / 无活适配器 /
        # 唤醒未被受理）⇒ **挂起**（不抛异常，不反噬收发），有界 FIFO 供会话注入腿回看。
        # 持久的那一份是 `flute_inbound_delivery` 台账（`get_inbound_delivery()`）；
        # 本队列只负责「让下一轮对话自己知道这件事」。
        self._pending_owner_relays: deque = deque(maxlen=UNHANDLED_INBOUND_MAX)
        # ── v4.3 过程叙述不出站：留痕队列 ──
        # 线上取证：中间自述被当业务回复发出。
        # 判据：「跳过 ≠ 变成'查不到为什么没发'」—— 跳过必须可查。
        #   _skipped_narration: 有界 FIFO，记录 目标 / 类别 / 原因 / 预览 / 时间
        self._skipped_narration: deque = deque(maxlen=SKIPPED_NARRATION_MAX)
        # ── v4.2 并发同目标 query：未闭合会话可见性 ──
        # 线上取证：牧羊人 12 秒内连发两条 query，各自
        # 开了独立 conversation —— 一条被占位回执闭合、另一条**静默悬挂**。
        # 判据：「没答」可以是事实，「没人知道没答」不能是事实。
        #   _open_conversations: sender → {conversation_id: 未闭合条目}
        #   _unclosed_conversations: 留痕队列（可查，随闭合自动消失）
        self._open_conversations: Dict[str, Dict[str, dict]] = {}
        self._unclosed_conversations: deque = deque(maxlen=UNHANDLED_INBOUND_MAX)
        self._concurrent_notified: set = set()  # 同一并发差异只推一次
        # ── v4.9 旁路可见：发送台账（D1）+ 署名对账（D2）──
        # 台账 = 「经适配器成功发出」的本地事实（有界 FIFO）；对账 = 台账 vs 库里
        # `sender = 自己` 的差集。判据见文件头 v4.9 段。
        #   _send_ledger: message_id / 目标 / 类型 / 时间 / leg
        self._send_ledger: deque = deque(maxlen=SEND_LEDGER_MAX)
        self._send_ledger_writes: int = 0        # 清理节流的计数（每 N 次写入扫一次 TTL）
        self._bypass_sends: deque = deque(maxlen=BYPASS_SENDS_MAX)   # 差集快照（只读可查）
        self._alerted_bypass_ids: deque = deque(maxlen=BYPASS_ALERTED_MAX)  # 去重第二道保险
        self._bypass_cursor: int = 0             # 对账游标（库中已看过的最大 id）
        self._last_reconcile_ts: float = 0.0     # 对账节流（两次最短间隔）
        self._bypass_batches: int = 0            # 告警批次计数（诊断用）
        # ── v1.2 协议协商（握手 / 分级 / 告警双通道 / 兜底通道）──
        # 自举：适配器自己坏了不能指望自己的通道 → 告警走 CLI（bridge）而不是牧笛连接。
        self._ws_conn: Any = None                     # 当前 WS 连接（回 hello_ack 用）
        self._server_hello: Dict[str, Any] = {}       # 服务端首帧 hello（能力声明）
        self._server_type_info: Dict[str, Dict[str, Any]] = {}  # 类型 → 真源声明（写告警文案用）
        self._server_alias_map: Dict[str, str] = {}   # alias → canonical（服务端真源给的）
        self._server_declared_types: Optional[frozenset] = None  # None = 未握手（老服务端）
        self._server_protocol_version: str = ""
        self._server_fingerprint: str = ""
        self._negotiation: Dict[str, Any] = {}        # 最近一次 protocol_status 回算
        self._negotiation_state: str = NEGOTIATED_UNKNOWN
        self._negotiation_signature: str = ""         # 差异签名（告警/注入去重键）
        self._negotiation_injection: str = ""         # 被动腿：一行状态（异常时才非空）
        self._injected_negotiation_signature: str = ""
        self._negotiation_alerts: deque = deque(maxlen=50)  # 已推告警留痕
        self._alerted_negotiation: set = set()        # 同一差异只推一次，不刷屏
        self._alerted_outbound: set = set()           # 同一类型出站被拒只推一次
        # Background WebSocket task
        self._ws_task: Optional[asyncio.Task] = None
        # v4.6 F4: 连接健康检查（本端自知失联的凭证）
        self._ws_health_task: Optional[asyncio.Task] = None   # 看门狗任务
        self._ws_last_rx: float = 0.0                         # 最近一次收到任何帧的时刻
        # v4.7 F4b（移植自牧羊人 d92231d）：「同一段静默只报一次」的状态位 ——
        # 判据是「状态」不是「轮次」；新连接 / 收到任一入站帧即复位（_note_inbound_frame）。
        self._ws_stale_warned: bool = False
        # v4.6 F4: 健康检查参数（**本 profile** 的值，见 _read_health_settings）
        self._ws_health: Dict[str, Any] = _read_health_settings()
        # aiohttp session (created in connect, closed in disconnect)
        self._session: Optional[aiohttp.ClientSession] = None

        # Optional Feishu mirror (lark-cli forwarding). Every value is read from THIS
        # profile's scope: a raw os.environ read is the launch profile's under multiplexing.
        self._bridge_enabled: bool = _scoped_env("FLUTE_BRIDGE_FEISHU").lower() == "true"
        self._feishu_chat_id: str = _scoped_env("FEISHU_HOME_CHANNEL")
        self._hermes_home: str = get_profile_hermes_home()

        # ── v4.10 · 恢复上一次进程留下的旁路状态（台账 / 游标 / 已告警水位）──
        # 放在这里（而不是上面 v4.9 那一段）的原因：状态文件路径要用
        # `self._hermes_home`，而它刚在上方赋值。fail-silent：读不到/损坏 ⇒ 当空。
        self._load_bypass_state()

        # ── v4.11 · 入站投递台账（持久 SQLite；见文件头 v4.11 段）──
        #   懒连接：**首次写入**才建库建表（冷启动不凭空造文件）；读写失败一律静默
        #   —— 台账是旁路设施，它坏了绝不能反噬收发主链路。
        #   `_inbound_ledger_writes` 只服务清理节流（每 N 次写入扫一次有界清理）。
        self._inbound_ledger_conn: Any = None
        self._inbound_ledger_writes: int = 0

        # ── v4.14 · 提问台账（持久 SQLite；见文件头 v4.14 段）──
        #   同一个 profile home、另一张表：入站台账答「这条入站怎么了」，本台账答
        #   「我问了 / 答了 / 还是没等到」。三条纪律同族：有界 / fail-silent / 幂等。
        self._ask_ledger_conn: Any = None
        self._ask_ledger_writes: int = 0

    @staticmethod
    def _read_env_var(key: str) -> str:
        """Read a value from THIS profile's secret scope (kept for existing call sites)."""
        return _scoped_env(key)

    # ── Lifecycle ───────────────────────────────

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        """Connect to Flute Post via WebSocket (/ws).

        ``is_reconnect`` is accepted for the gateway reconnect watcher's signature and needs no
        special handling here: the WS loop below owns reconnection and re-subscribes on its own.
        """

        if aiohttp is None:
            self._set_fatal_error(
                "missing_deps",
                "aiohttp is not installed. Run: pip install aiohttp",
                retryable=False,
            )
            return False

        token = await self._ensure_token()
        if not token:
            self._set_fatal_error(
                "no_token",
                "Cannot obtain flute_token — configure in config.yaml or start Flute server",
                retryable=False,
            )
            return False

        self._flute_token = token  # cached for reconnect

        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_read=90),
        )
        self._running = True

        if _ws_lib is None:
            self._set_fatal_error(
                "no_websockets",
                "websockets library not installed. Run: pip install websockets",
                retryable=False,
            )
            return False

        logger.info("[flute] Using WebSocket transport (v3.0)")
        self._ws_task = asyncio.create_task(self._ws_loop())

        self._mark_connected()
        logger.info(
            "[flute] Connected %s → %s  channels: %s",
            self.agent_id, self.endpoint, self.channels,
        )

        # v3.4: Sync Flute agents into Hermes channel directory so
        # send_message(target="flute:牧羊人") resolves correctly.
        asyncio.create_task(self._sync_agent_directory())

        return True

    async def disconnect(self) -> None:
        """Stop polling and close the HTTP session."""
        self._running = False

        if self._ws_task and not self._ws_task.done():
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
            self._ws_task = None

        if self._session:
            await self._session.close()
            self._session = None

        self._mark_disconnected()
        # v1.4: 连接没了 ⇒ 真源没了 —— 契约退回内置兜底（断连兜底，设计 §四）。
        set_contract(None)
        # v4.11: 台账连接随连接一起收（幂等；没有连接时是 no-op）。
        self.close_inbound_ledger()
        self.close_ask_ledger()
        # v4.14: 连接没了 ⇒ **再也没有入站读循环能解铃** —— 在等的提问一律解铃（原因写明），
        # 否则那些回合会白等到预算到点（真正的「无限挂起」反面：等到死线才是浪费）。
        released = ask_gateway.cancel_all(
            agent_id=self.agent_id, reason=ask_gateway.CANCEL_ADAPTER_GONE
        )
        if released:
            logger.info(
                "[flute] 断连 ⇒ 解铃在等的提问 %d 条（本端已无入站读循环，reply 不可能再到达）",
                released,
            )
        logger.info("[flute] Disconnected: %s", self.agent_id)

    # ── Inbound — WebSocket via /ws ──────────────────
    async def _ws_loop(self) -> None:
        """Connect to Flute via WebSocket (/ws endpoint).
        
        v3.0: Bidirectional WebSocket transport — replaces SSE.
        Uses websockets library with ping/pong keepalive.
        """
        backoff = 1.0
        max_backoff = 30.0

        # Derive WS endpoint: http://host:8765 → ws://host:8766/ws
        ws_endpoint = self.endpoint.replace("http://", "ws://").replace("https://", "wss://")
        # WS port = HTTP port + 1 (Flute convention)
        if ":" in ws_endpoint.split("//")[-1].split("/")[0]:
            # Has explicit port — increment it
            parts = ws_endpoint.split("//", 1)
            host_part = parts[1].split("/", 1)
            host, port_str = host_part[0].rsplit(":", 1)
            ws_port = int(port_str) + 1
            ws_host = f"{host}:{ws_port}"
            path = "/" + host_part[1] if len(host_part) > 1 else ""
            ws_url = f"{parts[0]}//{ws_host}{path}/ws?token={self._flute_token}"
        else:
            ws_url = f"{ws_endpoint}/ws?token={self._flute_token}"

        while self._running:
            try:
                logger.info("[flute] WS connecting to %s ...", ws_url)
                async with _ws_lib.connect(
                    ws_url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as ws:
                    backoff = 1.0
                    logger.info("[flute] WS connected: %s", self.agent_id)
                    # v1.2: 握手回帧需要这条连接（服务端 WS 从「只发」变「收一句话」）
                    self._ws_conn = ws
                    # v1.2: 重连即作废上次协商结论 —— 服务端 claims_active=0，
                    # 等新的 hello / hello_ack / protocol_status 重新定级。
                    self._server_declared_types = None
                    self._server_protocol_version = ""
                    self._server_fingerprint = ""
                    self._negotiation_state = NEGOTIATED_UNKNOWN
                    self._negotiation_injection = ""
                    # v1.4: 契约同样作废 —— 连不上时按**内置兜底契约**运行，
                    # 真源由下一次握手重新派生（断连兜底，设计 §四）。
                    set_contract(None)
                    # ── v4.13 D: 重连 ⇒ 本地会话状态缓存作废（stale）───────────
                    # 断连期间发生的事本实例全没看见 ⇒ 旧记忆不得用于裁决。
                    # 「状态未知 ⇒ 不本地裁决、交服务端」这条安全阀**保留**。
                    self._invalidate_conversation_cache(reason="ws_reconnect")
                    # v3.4: Sync agents on WS reconnect too
                    asyncio.create_task(self._sync_agent_directory())
                    # Reset message dedup on (re)connect
                    self._last_msg_id.clear()
                    # v4.6 F4: 拉起连接看门狗（定期 ping/pong，等不到 pong 即判失联 → 断开重连）
                    # v4.7 F4b: 新连接同样复位静默告警 —— 置位点统一走 _note_inbound_frame
                    self._note_inbound_frame()
                    if self._ws_health["check"]:
                        self._ws_health_task = asyncio.create_task(
                            self._ws_health_watchdog(ws)
                        )

                    async for raw in ws:
                        if not self._running:
                            return
                        self._note_inbound_frame()       # v4.6 F4: 有帧即新鲜；v4.7 F4b: 并复位静默告警
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        logger.info("[flute] WS raw: id=%s type=%s sender=%s", 
                                     msg.get("id"), msg.get("type", msg.get("msg_type")), msg.get("sender"))
                        self._dispatch_ws_message(msg)
                    self._ws_conn = None
                    # v4.6 F4: 连接结束 → 收掉看门狗（它自己也会因 ws 换代而退出）
                    if self._ws_health_task is not None:
                        self._ws_health_task.cancel()
                        self._ws_health_task = None

            except asyncio.CancelledError:
                return
            except _ws_lib.ConnectionClosed as e:
                if self._running:
                    logger.debug("[flute] WS disconnected: %s", e)
            except Exception as e:
                if self._running:
                    logger.error("[flute] WS error: %s: %s, reconnecting...", type(e).__name__, e)

            if self._running:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 1.5, max_backoff)

    def _note_inbound_frame(self) -> None:
        """记「刚收到帧」并**复位静默告警**。

        v4.7 F4b（移植自牧羊人 d92231d）：`_ws_last_rx` 的**每个**置位点（新连接 /
        收到任一入站帧）都必须走这里。否则「同一段静默只报一次」会退化成「一辈子只报
        一次」—— 有帧 ⇒ 复位 ⇒ 下一段静默重新告警。
        """
        self._ws_last_rx = time.time()
        self._ws_stale_warned = False

    async def _ws_health_watchdog(self, ws) -> None:
        """本端自知失联：定期 ping/pong 健康检查。行为：
          * 每 `interval` 秒发一次 WS 级 ping，在 `timeout` 内等 pong；
          * 等不到 ⇒ **判定失联**（ERROR 日志，带已静默时长）⇒ 主动断开 ⇒ `_ws_loop` 重连；
          * 收帧静默超过 `stale` ⇒ WARN（只提示，不断开空闲但正常的链路）；
            v4.7 F4b：**同一段静默只报一次**，收到入站帧后复位（见
            :meth:`_note_inbound_frame`）—— 复读 600 遍不是可观测性。

        间隔/超时/静默阈值都是本 profile 的配置值（`self._ws_health`，见
        `_read_health_settings`）。

        为什么不能只靠底层 keepalive：静默失效恰恰是「对端不发 FIN、事件循环又被打满」
        这一类场景 —— 那时底层心跳既没机会判死，也没有任何人会去重连。
        """
        while True:
            try:
                await asyncio.sleep(self._ws_health["interval"])
                if not self._running or self._ws_conn is not ws:
                    return  # 连接已换代 / 已停止 → 看门狗自行退场
                started = time.time()
                try:
                    pong_waiter = await ws.ping()
                    await asyncio.wait_for(pong_waiter, self._ws_health["timeout"])
                except asyncio.CancelledError:
                    return
                except (asyncio.TimeoutError, TimeoutError):
                    silent = time.time() - self._ws_last_rx
                    logger.error(
                        "[flute] WS health check FAILED: no pong within %gs "
                        "(%s, inbound silent %.0fs) ⇒ 判定失联，主动断开重连",
                        self._ws_health["timeout"], self.agent_id, silent,
                    )
                    await self._ws_force_close(ws)
                    return
                except Exception as e:
                    logger.error(
                        "[flute] WS health check ERROR: %s: %s (%s) ⇒ 判定失联，主动断开重连",
                        type(e).__name__, e, self.agent_id,
                    )
                    await self._ws_force_close(ws)
                    return
                latency_ms = (time.time() - started) * 1000
                silent = time.time() - self._ws_last_rx
                if silent > self._ws_health["stale"]:
                    # v4.7 F4b（移植自牧羊人 d92231d）：**同一段静默只报一次** ——
                    # 判据是「状态」，不是「轮次」。轮次判据（每 interval 一条）只是把
                    # 「连接健康」写成复读机：牧羊人侧实测全队三实例各刷 658~719 条/4h，
                    # 真问题会被自己的噪声淹没。复位点见 _note_inbound_frame()。
                    if not self._ws_stale_warned:
                        logger.warning(
                            "[flute] WS health WARN: pong ok (%.0fms) but no inbound frame "
                            "for %.0fs (%s)",
                            latency_ms, silent, self.agent_id,
                        )
                        self._ws_stale_warned = True
                else:
                    # 静默未超阈值 ⇒ 回到「未告警」状态（阈值可配，允许中途改动）
                    self._ws_stale_warned = False
                # v4.9 D2: 旁路对账随健康检查**周期**跑（本身有 60s 节流；库不可达静默降级）。
                # 挂在这里的原因：看门狗已经是「适配器活着时的周期性心跳」，旁路可见性
                # 不需要另起一条定时腿 —— 少一条腿就少一处能在重连/换代时泄漏的东西。
                try:
                    self.reconcile_sends()
                except Exception:  # 对账再怎么坏也不得弄死看门狗
                    logger.debug("[flute] 旁路对账异常（已忽略）", exc_info=True)
            except asyncio.CancelledError:
                return
            except Exception as e:  # 看门狗自身异常不得弄死连接或任务
                logger.error("[flute] WS health watchdog error (ignored): %s: %s",
                             type(e).__name__, e)
                return

    @staticmethod
    async def _ws_force_close(ws) -> None:
        """主动关掉一条已被判定失联的连接（`async for` 随即结束 → `_ws_loop` 重连）。"""
        try:
            await ws.close(code=1011, reason="health check timeout")
        except Exception:
            pass

    def _log_identity_once(self) -> None:
        """连上时打一行身份摘要（短 uid，不打 key）；没有 agent.json 就明说回落旧路径。"""
        if getattr(self, "_identity_logged", False):
            return
        self._identity_logged = True
        if self.identity is not None:
            logger.info(
                "[flute] identity: uid=%s handle=%s source=%s",
                self.identity.short(), self.identity.handle or "-", self.identity.source,
            )
        else:
            logger.info(
                "[flute] identity: 未找到 agent.json —— 按旧路径（flute_token + agent_id=%s）运行",
                self.agent_id,
            )

    async def _ensure_token(self) -> str | None:
        """Get or generate a flute_token for /connect authentication."""
        # Use configured token if available
        token = self.config.extra.get("flute_token", "")
        if token:
            self._log_identity_once()
            return token

        # Generate a new token via Flute API
        try:
            display = self.agent_id.split(":", 1)[-1] if ":" in self.agent_id else self.agent_id
            url = f"{self.endpoint}/api/v1/tokens/generate"
            async with aiohttp.ClientSession() as s:
                async with s.post(url, json={
                    "agent_id": self.agent_id,
                    "display_name": display,
                }, headers=(self.identity.auth_headers() if self.identity else None),
                        timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        token = data.get("token", "")
                        if token:
                            # Cache in config.extra + persist to config.yaml
                            self.config.extra["flute_token"] = token
                            self._save_token_to_config(token)
                            logger.info("[flute] Token generated: %s", self.agent_id)
                            return token
        except Exception as e:
            logger.warning("[flute] Token generation failed: %s", e)
        return None

    def _save_token_to_config(self, token: str) -> None:
        """Persist the generated token to config.yaml so it survives restarts."""
        try:
            import yaml, os
            hermes_home = get_profile_hermes_home()
            if not hermes_home:
                return
            config_path = os.path.join(hermes_home, "config.yaml")
            if not os.path.exists(config_path):
                return
            with open(config_path) as f:
                cfg = yaml.safe_load(f) or {}
            platforms = cfg.setdefault("platforms", {})
            flute = platforms.setdefault("flute", {})
            extra = flute.setdefault("extra", {})
            extra["flute_token"] = token
            with open(config_path, "w") as f:
                yaml.dump(cfg, f, allow_unicode=True, default_flow_style=False)
            logger.info("[flute] Token persisted to config.yaml")
        except Exception as e:
            logger.debug("[flute] Failed to persist token: %s", e)

    def _dispatch_ws_message(self, msg: dict) -> None:
        """Dispatch a single message from WebSocket to the gateway.
        
        All messages (DM + channel broadcast) arrive through /connect.
        Skips own messages, chat-type messages, and deduplicates by message id.
        
        A2A type semantics:
          chat  → bridge to Feishu only (no Agent reply)
          task  → multi-round OK + bridge
          query → reply once + bridge
          deliver → 交付结果（含失败）+ bridge；别名 done 等价

        v2.0: All types bridge to Feishu. chat type preserved (not dropped).
        v1.1 §5: 不可路由 / 未认识类型**不得静默丢弃** —— 走
        _report_unhandled_inbound()（日志含类型名 + 发送方 + 未处理队列 + 可见通知）。
        v1.2: 协商帧（connected / protocol_status）必须在此拦截 —— 它们**没有 id**，
        落到下面按 msg_id 去重的分支会被静默丢掉（握手就永远不会发生）。
        """
        # ── v1.2 协商帧：首帧 connected（含 hello）与差集回报 protocol_status ──
        event = msg.get("event")
        if event == "protocol_status" and isinstance(msg.get("data"), dict):
            self._handle_protocol_status(msg["data"])
            return
        if event == "connected" and isinstance(msg.get("data"), dict):
            self._handle_connected_frame(msg["data"])
            return

        # ── v1.5 审批决策控帧：`{"type":"approval_result",…}` ────────────────
        # 必须落在下面「按 msg_id 去重」**之前**：控帧没有 id（也不占 seq），
        # `msg.get("id", 0)` 会取到 0 ⇒ 被 `0 <= last` 当重复静默丢掉。
        # 处理完即返回：它不是一个回合，不派发事件、不写会话状态（设计 §11.1）。
        if str(msg.get("type") or msg.get("msg_type") or "") == APPROVAL_RESULT_FRAME_TYPE:
            self._handle_approval_result(msg)
            return

        msg_id = msg.get("id", 0)
        if msg_id <= self._last_msg_id.get("__global__", 0):
            return

        sender = msg.get("sender", "")
        if sender == self.agent_id:
            self._last_msg_id["__global__"] = msg_id
            return

        wire_type = msg.get("type", msg.get("msg_type", "chat"))
        # v1.1 (deliver 主名): `deliver` 与 `done` 是同一类型（主名 / deprecated 别名）。
        # 状态机、story 继承与出站默认类型统一走**规范名**，避免两个名字各写一套
        # 转移判定；线上报文（body）不改写。
        msg_type = _normalize_type(wire_type)
        self._last_inbound_type = msg_type

        # v4.7 §②: 会话归属 —— 本条的会话号（服务端给），以及按会话的索引键。
        # 从这里往下，同一份事实**同时**记两份：
        #   · `sender → 值`（旧）：会话未知时的兜底
        #   · `(sender, conversation_id) → 值`（v4.7）：会话已知时的**唯一**判据
        inbound_conv = self._inbound_conversation_id(msg)
        conv_key = self._conv_key(sender, inbound_conv)
        # 会话表：**任何**入站都记一份，供审批卡 / 进度上报回找会话。
        # 这个写入点早于类型分流（chat 走 `im_chat` 分支、不可路由类型提前 return
        # 时都不经过下面的 A2A 记账），而审批卡的会话解析恰恰只读这张表。
        # 键不只发送方：审批卡的 `chat_id` 是 `dm:<本端>:<对端>`，解析时按段逐个查
        # 这张表 ⇒ 两端 uid / 原样 chat_id 都记一份，才不会「对端名带冒号就查不到」。
        if conv_key:
            for _key in (sender, str(msg.get("sender_uid") or ""),
                         str(msg.get("target_uid") or ""),
                         str(msg.get("channel_id") or "")):
                if _key:
                    self._conversation_id_by_sender[_key] = inbound_conv
        # ── v4.14 提问-作答原语：本条是不是「我们正在等的那一条 reply」？─────────
        # 判据：类型是作答型（`reply`）**且**本实例登记了匹配的待答。命中 ⇒ 解铃
        # （`_resume_pending_ask`）：答案交还给**挂起的那个回合**、**不派发新回合**。
        # 位置：在会话状态落地**之前**读（下面要用它决定「是否作废上一回合的收尾声明」），
        # 在派发**之前**返回。没有待答时 `ask_entry is None` ⇒ 旧行为逐字不变。
        ask_entry = None
        if sender and msg_type == _normalize_type(ASK_ANSWER_TYPE):
            ask_entry = ask_gateway.resolve(
                agent_id=self.agent_id, peer=sender, conversation_id=inbound_conv,
                answer=self._inbound_content(msg), msg_id=str(msg_id),
            )
        if conv_key:
            self._last_inbound_type_by_conv[conv_key] = msg_type
            # v1.5: **同键同源**记下本会话最近一条入站的 msg_id —— §L1 出站抑制闸拿它
            # 去台账核对「这条入站是否已被中继成功」。放在同一个写入点 ⇒ 与类型索引
            # 永不错位（读得到类型的那个会话，一定读得到它的 msg_id）。
            self._last_inbound_msg_id_by_conv[conv_key] = msg_id
            # v4.10 D2: **同键同源**记入本条的**时刻** —— 下一期「发起闸」的短窗判据
            # 靠它（本期只备料，不实现闸）。放在这里而不是某个类型分支里的原因见
            # `_record_inbound_ts`：覆盖**全部**入站类型，尤其终态入站。
            self._record_inbound_ts(conv_key)
            # v4.8: **会话腿**状态机 —— 会话是跨体系对话的唯一锚点，所以「本会话
            # 现在处于哪一步」必须由入站类型落地（chat 是契约 bypass，不落地）。
            # 与 `_last_inbound_type_by_conv` 的区别：后者只服务出站**默认类型**的
            # 推导，本表服务**状态机校验与闭合** —— 二者同源（都吃 msg_type），
            # 因此不会出现「类型推导说能发、校验却说不能」的错位。
            # 只认形状可解析的会话号（`_conv_key` 已含该判据）—— 认不出就不发明会话。
            self._update_conv_state(conv_key[1], msg_type)
            # v4.6 投递归属：**新入站 = 新回合** —— 上一回合没写出的收尾声明作废
            # （声明是回合级的；跨回合残留会让「这一回合没声明」变成事实错误）。
            # v4.14 例外：本条入站**交还给了同一个回合**（待答解铃）⇒ 那不是新回合，
            # 上一回合的声明照旧有效（否则「先声明后提问」的收尾会被自己的答复抹掉）。
            if ask_entry is None:
                self._clear_closure_declarations(conv_id=conv_key[1])

        # ── v4.13 B-3: 入站帧带服务端会话回执 ⇒ **照它覆盖**本地缓存 ─────────
        # 位置在本地推断（上面那条 `_update_conv_state`）**之后**：回执是权威，
        # 推断只是没回执时的缓存。入站回执（`msg["conversation"]`）意味着「对方这条
        # 消息让本会话变成了什么状态」是服务端说的 —— 包括**对方闭合了会话**
        # （`closed=true`）这种本端闭不出来的事实（验收 4：不等被拒即为真）。
        # 没有该字段（服务端 `FLUTE_TERMINAL_GATE=off` / 老服务端）⇒ 读不到就当没有。
        self._apply_conv_receipt(
            msg.get("conversation"), conv_id=inbound_conv, source="inbound"
        )

        # v4.1: Track story_id from inbound task/feedback/reply/done for auto-inheritance
        inbound_story = msg.get("story_id", "")
        if inbound_story and msg_type in _canonical_group(_STORY_BOUND_TYPES):
            self._story_id_by_sender[sender] = inbound_story
            if conv_key:
                self._story_id_by_conv[conv_key] = inbound_story
            # v4.1: Also update state machine so _check_type sees cross-process state
            FluteAdapter._update_state(inbound_story, msg_type)
        elif msg_type in _canonical_group(_CONV_CLOSING_TYPES):
            self._story_id_by_sender.pop(sender, None)  # deliver/done 关闭 story
            if conv_key:
                self._story_id_by_conv.pop(conv_key, None)

        # v4.1: Track conversation_id from inbound for reply continuity
        if inbound_conv:
            self._conversation_id_by_sender[sender] = inbound_conv

        # v4.2: 未闭合会话跟踪 —— query/request 开启一轮「我等你回」，终态类型闭合。
        # 同 sender 已有**别的**未闭合会话 → 并发（各自开独立 conversation）：
        # 前一条必须被看见，不得静默悬挂。
        if inbound_conv:
            if _normalize_type(msg_type) in _canonical_group(_CONV_OPENING_TYPES):
                self._track_open_conversation(msg, msg_type, sender, inbound_conv)
            elif _normalize_type(msg_type) in _canonical_group(_CONV_CLOSING_TYPES):
                self._close_open_conversation(sender, inbound_conv)

        # v2.1: Track origin from inbound for auto-transmit (return-to-origin).
        # Remember the sender's propagated origin so our reply transmits it back.
        # v4.7: 同时按会话记一份（同对端两个会话时，origin 也不得互相覆盖）。
        inbound_origin = msg.get("origin", "")
        if inbound_origin:
            self._origin_by_sender[sender] = inbound_origin
            if conv_key:
                self._origin_by_conv[conv_key] = inbound_origin

        # v3.2: Only bridge OUTBOUND (own messages). Inbound messages
        # are the sender's responsibility — their bridge already forwarded.
        # Bridging both sides causes duplicate notifications in Feishu.

        # ── v4.14 提问-作答原语 · ③ 恢复：本条 reply 就是「我们在等的那一条」──────
        # 到此为止会话事实已全部落地（类型 / 时刻 / 状态机 / 回执 / origin）；接下来
        # **不派发事件**，把答案交还给挂起的那个回合（见 `_resume_pending_ask`）。
        # 这是设计不变量「对端不因非收尾消息被唤醒 / 不制造额外 inbound 回合」的落点：
        # 消费掉 ⇒ 这一次入站**不进** Agent 上下文，它已经以**工具结果**的形式进去了。
        if ask_entry is not None:
            self._resume_pending_ask(ask_entry, msg, msg_id=msg_id, msg_type=msg_type)
            return

        # v1.1 §5: 不可路由 / 未认识类型**绝不允许静默丢弃**。
        # 出站失败是「响」的（有 SendResult.error），入站失败过去是「哑」的
        # （收不到、不提示、不见）—— 这里补齐：落日志（类型名 + 发送方 agent_id）
        # + 记入未处理队列 + 可见通知（_report_unhandled_inbound）。
        # v4.11: 三个出口**都**向持久投递台账写一条终态 disposition（见文件头 v4.11 段）——
        # 「这条消息后来怎么了」从此是跨进程可查的事实，而不是进程内 deque 里的一行。
        if wire_type not in _FLUTE_TYPES:
            self._report_unhandled_inbound(msg, wire_type, sender, reason="unknown_type")
            self._record_inbound_delivery(
                msg, msg_type=msg_type,
                disposition=DISPOSITION_NOT_ROUTABLE, detail="reason=unknown_type",
            )
            self._last_msg_id["__global__"] = msg_id
            return

        # 轴一「是否回话」：只有 _ROUTING_TYPES 派发事件；answer/chat 一律**不派发、零出站**。
        # 轴二「是否可达」：**所有入站都要可达** —— 由 _report_unhandled_inbound
        # 内部按类型分流：context-only（answer/chat）走「原文双可达」（被动注入腿 + 飞书可见），
        # 其余不可路由类型沿用告警腿。台账终态**据实**分别记 context_only / not_routable。
        # 会话模式分流（三种，不混用）：
        #   · 人 ↔ 人 / 人 ↔ 智能体 ⇒ IM：`chat` 也要派发（要回话），但不进 A2A 状态机
        #   · 智能体 ↔ 智能体 ⇒ A2A：task/request/feedback/deliver 记账
        # 判据看**发送方 kind**，而不是类型名：同一条 chat，人发的是对话，
        # 智能体发的是通知（零出站，保持原语义）。
        im_chat = (
            wire_type == "chat"
            and str(msg.get("sender_kind") or "") == "human"
            and str(msg.get("channel_id") or "").startswith("dm:")
        )
        if wire_type not in _ROUTING_TYPES and not im_chat:
            self._report_unhandled_inbound(msg, wire_type, sender, reason="not_routable")
            context_only = _normalize_type(msg_type) in _SILENT_INBOUND_TYPES
            self._record_inbound_delivery(
                msg, msg_type=msg_type,
                disposition=(DISPOSITION_CONTEXT_ONLY if context_only
                             else DISPOSITION_NOT_ROUTABLE),
                detail=("reason=no_reply_by_design" if context_only
                        else "reason=not_routable"),
            )
            self._last_msg_id["__global__"] = msg_id
            return

        # v4.11: **先建事件再落台账** —— 「事件建不出来」是另一条终态（`not_routable`），
        # 不能先写 `dispatched` 再往回退（终态只许前进，见 DISPOSITION_RANK）。
        # `wake_accepted` 由 _dispatch_event 回填（网关**真的接住**了吗）。
        event = self._build_message_event(msg)
        if event is None:
            logger.warning(
                "[flute] Inbound %s from=%s id=%s — event build failed, not routed",
                msg_type, sender, msg_id,
            )
            self._record_inbound_delivery(
                msg, msg_type=msg_type, disposition=DISPOSITION_NOT_ROUTABLE,
                detail="event_build_failed",
            )
            self._last_msg_id["__global__"] = msg_id
            return

        self._record_inbound_delivery(
            msg, msg_type=msg_type, disposition=DISPOSITION_DISPATCHED,
        )
        logger.info(
            "[flute] Inbound dispatch: type=%s from=%s id=%s channel=%s conversation=%s",
            msg_type, sender, msg_id, msg.get("channel_id", ""), inbound_conv or "-",
        )
        asyncio.create_task(self._dispatch_event(event))

        # ── v1.3 C3（甲-b）· 分身 → 本体 中继腿（见文件头 v1.3 段）──
        # 与 `_dispatch_event` **并行**调度：中继腿要 await 本体的网关受理，而
        # `_dispatch_ws_message` 是同步入口（WS 读循环）—— 绝不能在这里阻塞等本体。
        # 中继只对 `OWNER_RELAY_TYPES`（= request 全量）发生；分身的上下文照旧拿到原文
        # （另由 `_owner_relay_notice()` 注入一行「这是转述」，防止分身重复应答）。
        if msg_type in OWNER_RELAY_TYPES:
            asyncio.create_task(self._relay_to_owner(msg, msg_id))

        self._last_msg_id["__global__"] = msg_id

    # ── v1.1 §5「入站漏消息」: 不可路由类型绝不静默 ──────────────
    # 轴二「内容可达」收口：本函数是「不派发事件的入站」唯一出口，
    # 内部按**轴一/轴二**分流 —— 见下方 docstring 与 `_SILENT_INBOUND_TYPES` 段。

    def _report_unhandled_inbound(
        self, msg: dict, msg_type: str, sender: str, *, reason: str
    ) -> None:
        """未派发事件的入站消息 → **一律可达**（绝不静默）。

        原则：**出站失败是「响」的，入站失败不能是「哑」的。**
        按轴一 / 轴二分流（判据见 `_SILENT_INBOUND_TYPES` 段）：

        · **context-only（answer / chat）** ——
            轴一：**不需要回话** ⇒ 不派发事件、零出站（保持既有终态语义）；
            轴二：**内容必须可达**。旧实现把轴二当成轴一的派生（「无需动作 ⇒ 无需知道」），
              于是这两个类型只剩一行 DEBUG，人与 Agent **两头都拿不到原文**（本次要修的缺陷）：
                ① 原文进被动注入腿（`_context_only_entry`）⇒ 下一轮 Agent 上下文可见；
                ② 飞书可见（`_notify_unhandled_inbound` 的 `kind=context_only` 分支，
                   复用 `_bridge_to_feishu_v2` 腿），原文带上。
            这两种类型**不进** `_unhandled_inbound` 队列 —— 它们不是「未处理」，是「按设计
            无需处置」；混进去会让 `_pending_unhandled_notice()` 说假话。

        · **其余不可路由（未知类型 / 事件建不出来等）** —— 三条腿：
            ① 落日志（WARNING，含**类型名 + 发送方 agent_id**，可 grep 追溯）
            ② 记入未处理队列（绝不静默丢弃，`get_unhandled_inbound()` 可查）
            ③ 可见通知（bridge 直发，自举：用 lark-cli，同一条差异只推一次）
        """
        if _normalize_type(msg_type) in _SILENT_INBOUND_TYPES:
            entry = self._context_only_entry(msg, msg_type, sender, reason=reason)
            logger.info(
                "[flute] Inbound type=%s from=%s id=%s — no-reply by design; content "
                "delivered (context injection + human notice, reason=%s)",
                msg_type, sender, entry["id"], reason,
            )
            self._notify_unhandled_inbound(entry)
            return

        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "id": msg.get("id"),
            "channel_id": msg.get("channel_id", ""),
            "type": msg_type,
            "sender": sender,
            "reason": reason,
            "notified": False,
        }
        self._unhandled_inbound.append(entry)
        logger.warning(
            "[flute] Unroutable inbound message (NOT delivered to agent): "
            "type=%s from=%s id=%s channel=%s reason=%s — recorded in unhandled queue",
            msg_type, sender, entry["id"], entry["channel_id"], reason,
        )
        self._notify_unhandled_inbound(entry)

    @staticmethod
    def _inbound_content(msg: dict) -> str:
        """入站正文（structured 消息优先取结论，退化到 content/text）。"""
        raw = str(msg.get("content", msg.get("text", "")) or "")
        summary = str(msg.get("summary") or "")
        if summary and raw:
            return f"[结论] {summary}\n{raw}"
        return summary or raw

    def _context_only_entry(
        self, msg: dict, msg_type: str, sender: str, *, reason: str
    ) -> dict:
        """构造一条 context-only（answer/chat）入站的可达化条目 → 暂存进注入队列。

        队列是**有界**的（`CONTEXT_ONLY_INBOUND_MAX`）；正文按 `CONTEXT_ONLY_CONTENT_LIMIT`
        截断（防超长正文顶爆下一轮上下文预算，截断处标注省略字数）。
        """
        content = self._clip_context_content(self._inbound_content(msg))
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "id": msg.get("id"),
            "channel_id": msg.get("channel_id", ""),
            "type": msg_type,
            "sender": sender,
            "reason": reason,
            "kind": "context_only",
            "content": content,
            "notified": False,
            "injected": False,
        }
        self._pending_context_content.append(entry)
        return entry

    @staticmethod
    def _clip_context_content(text: str) -> str:
        """单条正文截断（保留全文语义：超出时标注被省略的字数）。"""
        text = str(text or "")
        limit = max(1, int(CONTEXT_ONLY_CONTENT_LIMIT))
        if len(text) <= limit:
            return text
        return f"{text[:limit]}…(+{len(text) - limit}字)"

    def get_pending_context_content(self) -> List[dict]:
        """context-only 入站原文队列（只读快照）：答「哪些 answer/chat 已保证可达」。"""
        return [dict(e) for e in self._pending_context_content]

    def _notify_unhandled_inbound(self, entry: dict) -> None:
        """Make a non-actionable inbound message visible (deduped).

        · 未处理（未知类型）：按 `type:reason` 去重（同一条差异只推一次）；
        · context-only（answer/chat）：**按 msg_id 去重** —— 每条正文不同，按类型去重会把
          后续答复全吞掉；且必须**把原文带上**（「内容可达」是本卡收口的核心）。
        """
        kind = str(entry.get("kind") or "unhandled")
        if kind == "context_only":
            seen, key = self._context_notified, str(entry.get("id"))
        else:
            seen, key = self._unhandled_notified, f"{entry['type']}:{entry['reason']}"
        if key in seen:
            entry["notified"] = True  # 已提示过同类差异，此处只计数
            return

        seen.add(key)
        entry["notified"] = True
        if kind == "context_only":
            self._notify_context_only_inbound(entry)
            return

        # v4.11: `request` 已启用入站路由（v1.3 定稿）⇒ 原先那条「request 路由属设计层
        # 议题」的提示成了假话，删掉；这里只留**真的**可执行动作。顺带修正陈旧路径
        # （旧文案写的 `gateway/platforms/flute.py` 早已搬进插件目录）。
        fix_hint = (
            "升级牧笛适配器：plugins/platforms/flute/adapter.py 的 "
            "_FLUTE_TYPES / _ROUTING_TYPES 需同步服务端契约；"
            "本条终态见持久台账 get_inbound_delivery()（重启后仍在）。"
        )
        text = (
            f"⚠️ 收到无法路由的牧笛消息（本 Agent 不会处理，但未丢弃）\n"
            f"- 类型：{entry['type']}\n"
            f"- 发送方：{entry['sender'] or '(未知)'}\n"
            f"- 原因：{_UNHANDLED_REASONS.get(entry['reason'], entry['reason'])}\n"
            f"- 未处理队列：{len(self._unhandled_inbound)} 条"
            f"（get_unhandled_inbound() 可查）\n"
            f"- 投递台账：get_inbound_delivery()（持久，重启后仍在）\n"
            f"- 处理：{fix_hint}"
        )
        # 自举通道：bridge 走 lark-cli 直发，不依赖适配器的牧笛连接
        self._bridge_to_feishu_v2(
            {"content": text}, entry["sender"] or "牧笛", "unhandled", direction="inbound"
        )

    def _notify_context_only_inbound(self, entry: dict) -> None:
        """人类可见腿：把 context-only（answer/chat）入站的**原文**送到飞书。

        判据：**「无需回话」≠「人类不需要知道内容」。**（本卡收口：对方发来的内容，
        本就该让人类看得到。）复用与未处理告警**同一个** bridge 腿（`_bridge_to_feishu_v2`，
        走 lark-cli 自举通道，不依赖适配器的牧笛连接）。
        """
        body = entry.get("content") or "(空正文)"
        text = (
            f"- 类型：{entry.get('type')}\n"
            f"- 发送方：{entry.get('sender') or '(未知)'}\n"
            f"- 正文：\n{body}\n"
            f"- 说明：本条为设计上的终态（answer 已结束该会话 / chat 为纯 FYI）"
            f"——适配器**不会回话**、不产生任何动作；此处仅作知情。\n"
            f"- 投递台账：get_inbound_delivery({entry.get('id')})"
        )
        self._bridge_to_feishu_v2(
            {"content": text}, entry.get("sender") or "牧笛", "context_only", direction="inbound"
        )

    def get_unhandled_inbound(self) -> List[dict]:
        """未处理入站消息队列（只读快照）。任何羊/工具都可查，不做静默丢弃。"""
        return [dict(e) for e in self._unhandled_inbound]

    def _pending_unhandled_notice(self) -> str:
        """会话注入腿：把尚未在会话中出现过的未处理项汇总成一行。

        对齐「被动腿 · 会话注入」的既有口径
        —— 只在**有异常时**注入，正常状态零成本。
        """
        pending = [e for e in self._unhandled_inbound if not e.get("injected")]
        if not pending:
            return ""
        by_type: Dict[str, int] = {}
        for e in pending:
            key = f"{e['type']}({e['reason']})"
            by_type[key] = by_type.get(key, 0) + 1
        for e in pending:
            e["injected"] = True
        detail = "、".join(f"{k} × {v}" for k, v in by_type.items())
        return (
            f"[flute-adapter] ⚠️ 有 {len(pending)} 条入站消息未投递给 Agent：{detail}。"
            f"原因与修复见适配器日志/飞书通知；完整记录：get_unhandled_inbound()。"
        )

    def _pending_context_content_notice(self) -> str:
        """会话注入腿（轴二 · 被动腿）：把 context-only（answer/chat）入站的**原文**
        注入下一轮 Agent 上下文 —— **「无需回话」≠「无需知道」。**

        背景：`answer`/`chat` 不派发事件（轴一：不回话），但旧实现把它
        当成「不需要知道」，只留一行 DEBUG ⇒ 内容对人与 Agent 都不可达。本腿是「可达」的
        入口之一：原文进上下文。

        口径（与 `_pending_unhandled_notice` 同族）：
          · 只在队列里有**尚未注入**的条目时产出（正常态零成本）；
          · 产出即标记 `injected`（同一条只注入一次，不刷屏）；
          · 形状（本卡硬要求）：**前缀 + 发送方 + 原文**，且**显式写明「无需回复」**
            —— 必须让模型读出「会话已结束，不要产生任何动作」。
        """
        pending = [e for e in self._pending_context_content if not e.get("injected")]
        if not pending:
            return ""
        for e in pending:
            e["injected"] = True
        lines = [
            "[flute-adapter] 以下入站消息属「**无需回话**」类型（answer 已结束该会话 / "
            "chat 为纯 FYI）——内容仅供你知情：**无需任何动作、无需回复、不要产生任何出站**。"
        ]
        for e in pending:
            body = e.get("content") or "(空正文)"
            lines.append(
                f"- （{e.get('type')}）来自 {e.get('sender') or '(未知)'}：{body}"
            )
        return "\n".join(lines)

    # ── v4.2 并发同目标 query：未闭合会话不得静默悬挂 ────────────────
    #
    # 线上取证（02:21:01 / 02:21:13）：牧羊人 12 秒内连发
    # 两条 query，各自开了**独立 conversation** —— 一条被占位回执（answer）闭合，
    # 另一条既没被回、也没有任何人知道它还在开状态（真悬挂）。
    # 判据：**「没答」可以是事实，「没人知道没答」不能是事实。**
    # 三条腿同 v1.1 §5：① 日志（sender + conversation_id）② 留痕队列（可查）
    # ③ 可见通知 + 会话注入（下一轮对话就知道自己还欠一条答复）。
    # 注意：这里只做**可见性**，不做补答 —— 补答与否是业务裁定，框架不替智能体决定。

    def _track_open_conversation(
        self, msg: dict, msg_type: str, sender: str, conv_id: str
    ) -> None:
        """入站 query/request → 记一条「未闭合」；同 sender 已有别的 → 报告并发。

        `surfaced`：这条会话是否已在 Agent 眼前出现过。
          · 消息**自己**开的会话 → 它就在 Agent 眼前，不必再自报一遍（True）
          · 被卷进并发（旧会话）的那条 → 重新置 False，让下一条消息把它顶出来，
            因为「旧的那条还没人回」恰恰是这一轮才产生的信息
        """
        open_convs = self._open_conversations.setdefault(sender, {})
        stale = [c for c in open_convs if c != conv_id]
        open_convs[conv_id] = {
            "sender": sender,
            "conversation_id": conv_id,
            "msg_id": msg.get("id"),
            "type": msg_type,
            "preview": str(msg.get("content", ""))[:60],
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "surfaced": True,
        }
        if stale:
            for c in stale:
                # 被卷进并发的那条才是真正可能悬挂的那条 → 标出来 + 重新顶到台前
                open_convs[c]["concurrent"] = True
                open_convs[c]["surfaced"] = False
            self._report_concurrent_query(sender, conv_id, stale)

    def _close_open_conversation(self, target: str, conv_id: str = "") -> None:
        """业务答复落地 / 对方终态 → 该会话不再「未闭合」。"""
        if not target:
            return
        open_convs = self._open_conversations.get(target)
        if not open_convs:
            return
        if conv_id and conv_id in open_convs:
            open_convs.pop(conv_id, None)
        elif not conv_id:
            # 服务端未透传会话号 → 只能关最旧的那条（宁可多留一条可见，不少留）
            oldest = sorted(open_convs, key=lambda c: str(open_convs[c].get("ts") or ""))
            if oldest:
                open_convs.pop(oldest[0], None)
        if not open_convs:
            self._open_conversations.pop(target, None)

    def _report_concurrent_query(
        self, sender: str, new_conv: str, stale: List[str]
    ) -> None:
        """并发同目标 query：留痕 + 日志 + 可见通知（同一条差异只推一次）。"""
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "sender": sender,
            "new_conversation_id": new_conv,
            "open_conversation_ids": list(stale),
            "notified": False,
        }
        self._unclosed_conversations.append(entry)
        logger.warning(
            "[flute] 并发同目标 query：sender=%s 新会话=%s 未闭合旧会话=%s —— "
            "旧会话仍等在开状态，已记入未闭合队列（get_unclosed_conversations()）",
            sender, new_conv, ",".join(stale),
        )
        key = f"{sender}:{len(stale)}"
        if key in self._concurrent_notified:
            entry["notified"] = True  # 已提示过同类差异，此处只留痕
            return
        self._concurrent_notified.add(key)
        entry["notified"] = True
        text = (
            "⚠️ 同一目标短窗口并发 query（各自开了独立会话）\n"
            f"- 发送方：{sender or '(未知)'}\n"
            f"- 新会话：{new_conv}\n"
            f"- 仍未闭合：{'、'.join(stale)}\n"
            "- 处理：仍等在开状态的那条会被注入下一次对话（"
            "get_unclosed_conversations() 可查），必须补答或明确作废，不得静默。"
        )
        # 自举通道：bridge 走 lark-cli 直发，不依赖适配器的牧笛连接
        self._bridge_to_feishu_v2(
            {"content": text}, sender or "牧笛", "concurrent_query", direction="inbound"
        )

    def get_unclosed_conversations(self) -> List[dict]:
        """未闭合会话快照（只读）：任何一层都能答出「还欠谁一条答复」。"""
        out: List[dict] = []
        for sender in sorted(self._open_conversations):
            for conv_id in sorted(self._open_conversations[sender]):
                out.append(dict(self._open_conversations[sender][conv_id]))
        return out

    # ── v4.3 过程叙述不出站：留痕两条腿（日志 + 可查队列）──────────────────
    # 线上取证：中间自述被当业务回复发出。
    # 判据：**「跳过」不是「发送失败」，但也不是「静默」** —— 跳过必须答得出
    #       「谁、什么类别、为什么没发、发了多长」。
    # 判据原文：「出站失败要响，误发要有痕」—— 跳过 ≠ 变成「查不到为什么没发」。
    # 这里只做**可见性**，不做补救：整段丢不丢、要不要改成 chat，是设计裁定的事。

    def _record_skipped_narration(self, chat_id: str, content: Any) -> None:
        """过程叙述被跳过 → 日志（人看）+ 有界队列（机器查）。"""
        text = str(content or "")
        reason = PROCESS_NARRATION_SKIP_REASON
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "chat_id": str(chat_id or ""),
            "kind": "process_narration",
            "reason": reason,
            "chars": len(text),
            "preview": text[:60].replace("\n", " "),
        }
        self._skipped_narration.append(entry)
        logger.info(
            "[flute] 跳过过程叙述（I'll start / Let me … 之类的中间自述与工具调用叙述不出站）："
            "to=%s kind=process_narration reason=%s chars=%d "
            "—— 只有「最终的回复」才是真正的回复消息（可查 get_skipped_process_narration()）",
            entry["chat_id"] or "(未知)",
            reason,
            entry["chars"],
        )

    def get_skipped_process_narration(self) -> List[dict]:
        """被跳过的过程叙述快照（只读）：答「为什么这条没发出去」。"""
        return [dict(e) for e in self._skipped_narration]

    def _unclosed_conversation_notice(self) -> str:
        """会话注入腿：把「仍等在开状态、且还没在会话里出现过」的会话汇总一行。

        只在有未闭合会话时注入，正常态零成本（对齐 _pending_unhandled_notice）。
        """
        entries = self.get_unclosed_conversations()
        pending = [e for e in entries if not e.get("surfaced")]
        if not pending:
            return ""
        for e in pending:
            self._open_conversations[e["sender"]][e["conversation_id"]]["surfaced"] = True
        detail = "、".join(
            f"{e['sender']}（{e['conversation_id']}{'，并发' if e.get('concurrent') else ''}）"
            for e in pending
        )
        return (
            f"[flute-adapter] ⚠️ 有 {len(pending)} 条会话仍未闭合（对方还在等答复）：{detail}。"
            f"这些会话的回复槽没有被任何人占用；请补答或明确作废，"
            f"完整记录：get_unclosed_conversations()。"
        )

    # ── v4.9 旁路可见（一）：发送台账 ────────────────────────────────────
    # 判据：**「经适配器发出」必须答得出「走的哪条腿」。**
    #   过去出站只剩一个 SendResult 返回值（调用方拿到就扔）：事后要回答「这条消息到底经没经
    #   适配器」只能靠人工翻库、比对 origin 列。台账把它变成一条本地事实。

    def _record_send_ledger(
        self,
        *,
        message_id: Any,
        target: str,
        msg_type: str,
        leg: str,
        conversation_id: str = "",
    ) -> None:
        """记一行「经适配器**成功**发送」。

        fail-silent 是硬要求：台账是旁路设施，它写失败（结构异常、内存压力）**绝不能**
        反噬发送主链路 —— 调用方已经在拿到 2xx 之后，消息早发出去了。
        """
        try:
            now = time.time()
            self._send_ledger.append({
                "ts": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)),
                "epoch": now,
                "message_id": str(message_id or ""),
                "target": str(target or ""),
                "msg_type": _normalize_type(str(msg_type or "")),
                "conversation_id": str(conversation_id or ""),
                "leg": str(leg or SEND_LEG_HTTP),
            })
            self._send_ledger_writes += 1
            # 清理节流：不逐条扫 TTL（每次发送都遍历一遍台账是白给的成本）
            if SEND_LEDGER_SWEEP_EVERY <= 1 or self._send_ledger_writes % SEND_LEDGER_SWEEP_EVERY == 0:
                self._sweep_send_ledger(now)
            # v4.10: 落盘 —— 台账是**跨进程的事实**，重启后必须还在（否则库里那批
            # 「其实经适配器正常发出」的历史消息会被当成旁路重新告警）。失败静默
            # （_save_bypass_state 自带 try/except，绝不反噬发送）。
            self._save_bypass_state()
        except Exception:  # 台账写入失败不得影响发送
            logger.debug("[flute] 发送台账写入失败（已忽略，不影响发送）", exc_info=True)

    def _sweep_send_ledger(self, now: Optional[float] = None) -> int:
        """TTL 清理：台账只服务近期对账，过期行清掉（deque 左端最旧）。返回清理条数。"""
        cutoff = (time.time() if now is None else now) - SEND_LEDGER_TTL
        removed = 0
        try:
            while self._send_ledger:
                first = self._send_ledger[0]
                try:
                    ts = float(first.get("epoch") or 0.0)
                except (TypeError, ValueError, AttributeError):
                    ts = 0.0
                if ts >= cutoff:
                    break
                self._send_ledger.popleft()
                removed += 1
        except Exception:  # 清理失败只影响内存占用，不影响任何判定
            logger.debug("[flute] 发送台账清理失败（已忽略）", exc_info=True)
        return removed

    def get_send_ledger(self) -> List[dict]:
        """发送台账快照（只读）：答「哪些消息经过我、各走的哪条腿」。"""
        return [dict(e) for e in self._send_ledger]

    def _ledger_message_ids(self) -> set:
        """台账里已记账的 message_id 集合（对账的**认领凭据**）。"""
        out: set = set()
        for entry in self._send_ledger:
            mid = str(entry.get("message_id") or "")
            if mid:
                out.add(mid)
        return out

    # ── v4.9 旁路可见（二）：署名对账 + 告警 ──────────────────────────────
    # 判据：**库里 `sender = 自己` 而台账里没有 ⇒ 这条没走适配器。**
    # 只读库（硬约束）、有界、去重、失败静默降级 —— 对账是旁路设施，不得折磨收发主链路。

    def _bypass_source_ready(self) -> bool:
        """对账前置：有自身署名 + 配了库路径（FLUTE_DB）。

        未配 FLUTE_DB ⇒ **静默停用**，不猜路径：猜出来的库可能根本不是本 profile 的，
        那会把别人的消息报成本人的旁路（误报比不报更伤告警可信度）。
        """
        if not self.agent_id:
            return False
        try:
            return bool(_flute_db_path())
        except Exception:
            return False

    @staticmethod
    def _db_epoch(value: Any) -> float:
        """库中 `YYYY-MM-DD HH:MM:SS`（schema 默认 `datetime('now','localtime')`）→ epoch。"""
        return time.mktime(time.strptime(str(value), "%Y-%m-%d %H:%M:%S"))

    @staticmethod
    def _same_peer(channel_id: str, target: str) -> bool:
        """是不是同一个对端？

        库存的是**服务端解析后的频道号**（`dm:a:b`），而调用方给的 target 可能是
        `agent_id`（`/messages/to` 那条腿）——两者形态不同但指向同一个对端。按 `:` 分段
        做包含判定（保守：段全中才算），避免把「认识的对端」判成陌生人而误告警。
        """
        if not channel_id or not target:
            return False
        if channel_id == target:
            return True
        parts = set(channel_id.split(":"))
        return all(p and p in parts for p in target.split(":"))

    def _read_bypass_rows(
        self, *, floor_ts: float, ceil_ts: float, since_id: int
    ) -> List[dict]:
        """只读查库：本署名、`id > since_id`、时间落在 `[floor, ceil)` 的消息。

        为什么用 `file:…?mode=ro` 而不是普通连接：对牧笛库**只读**是硬约束（多进程共享
        同一个库文件），URI 只读模式让「误写」在连接层就不可能发生，而不是靠调用方自觉。
        库不可达 / 无表 / 无权限 ⇒ 抛异常，由调用方静默降级。
        """
        import sqlite3
        from urllib.parse import quote

        path = _flute_db_path()
        fmt = "%Y-%m-%d %H:%M:%S"
        floor_s = time.strftime(fmt, time.localtime(floor_ts))
        ceil_s = time.strftime(fmt, time.localtime(ceil_ts))
        sql = (
            "SELECT id, channel_id, sender, msg_type, content, created_at,"
            " to_name, story_id, conversation_id FROM flute_messages"
            " WHERE sender = ? AND id > ? AND created_at >= ? AND created_at < ?"
            " ORDER BY id ASC LIMIT ?"
        )
        conn = sqlite3.connect(f"file:{quote(str(path))}?mode=ro", uri=True, timeout=3.0)
        try:
            conn.row_factory = sqlite3.Row
            return [
                dict(r)
                for r in conn.execute(
                    sql,
                    (self.agent_id, int(since_id), floor_s, ceil_s, BYPASS_SENDS_MAX),
                ).fetchall()
            ]
        finally:
            conn.close()

    def _claimed_by_idless_ledger(self, row: dict) -> bool:
        """兜底腿拿不到 message_id 时的认领：同对端 + 同类型 + 近时刻 ⇒ 是自己发的。

        为什么需要这条：CLI 兜底腿的 id 靠解析 stdout 里的 `id=…`；解析不到时台账那行的
        `message_id` 是空串，按 id 比对必然把**我们自己发过的**消息误报成旁路。误报会毁掉
        告警的可信度（比漏报更伤），所以让「空 id」的行按三元组认领一次。
        """
        for led in self._send_ledger:
            if led.get("message_id"):
                continue
            if str(led.get("msg_type") or "") != _normalize_type(str(row.get("msg_type") or "")):
                continue
            if not self._same_peer(str(row.get("channel_id") or ""), str(led.get("target") or "")):
                continue
            try:
                delta = abs(float(led.get("epoch") or 0.0) - self._db_epoch(row.get("created_at")))
            except (TypeError, ValueError):
                continue
            if delta <= BYPASS_MATCH_WINDOW_SECONDS:
                return True
        return False

    def _classify_bypass(self, row: dict, ledger_ids: set) -> Optional[dict]:
        """库中一行 → 旁路条目；已被台账认领 → None（不是旁路）。"""
        try:
            rid = str(row.get("id") or "")
            if not rid:
                return None
            if rid in ledger_ids or self._claimed_by_idless_ledger(row):
                return None
            content = " ".join(str(row.get("content") or "").split())
            return {
                "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
                "id": rid,
                "sender": str(row.get("sender") or ""),
                "target": str(row.get("channel_id") or ""),
                "to_name": str(row.get("to_name") or ""),
                "msg_type": _normalize_type(str(row.get("msg_type") or "")),
                "created_at": str(row.get("created_at") or ""),
                "conversation_id": str(row.get("conversation_id") or ""),
                "chars": len(content),
                "preview": content[:BYPASS_SUMMARY_LIMIT],
                "notified": False,
            }
        except Exception:  # 单行解析失败不得拖垮整批对账
            logger.debug("[flute] 旁路条目解析失败（跳过该行）", exc_info=True)
            return None

    def reconcile_sends(
        self, *, now: Optional[float] = None, force: bool = False
    ) -> List[dict]:
        """署名对账：台账 vs 库中 `sender = 自己` 的差集 = **旁路发送**。

        返回本轮**新发现**的旁路条目（空 = 无差集 / 被节流 / 库不可达）。
        三条纪律：
          · **只读库** —— 连接即 `mode=ro`，见 `_read_bypass_rows`
          · **有界 + 去重** —— 快照队列有上限；游标（库中已看过的最大 id）+ 已告警 id
            水位两道保险，同一批差集不会重复告警
          · **fail-silent** —— 任何异常（库不可达 / schema 不符 / sqlite 缺失）都吞掉并
            静默降级：对账停摆可以，打扰收发主链路不行
        """
        try:
            now_ts = time.time() if now is None else float(now)
            if not self._bypass_source_ready():
                return []
            if not force and (now_ts - self._last_reconcile_ts) < BYPASS_RECONCILE_MIN_INTERVAL:
                return []
            self._last_reconcile_ts = now_ts

            floor_ts = now_ts - BYPASS_LOOKBACK_SECONDS
            # 宽限：比 ceil 更新的行留给下一轮 —— 发送在途时「库里有、台账还没写」是正常竞态，
            # 当场判定就会把**我们自己刚发的**消息报成旁路。
            ceil_ts = now_ts - BYPASS_GRACE_SECONDS
            if ceil_ts <= floor_ts:
                return []

            rows = self._read_bypass_rows(
                floor_ts=floor_ts, ceil_ts=ceil_ts, since_id=self._bypass_cursor
            )
            if not rows:
                return []
            # 游标只推进到本页最大 id：被 LIMIT 截掉的（id 更大）下一轮继续看，不漏。
            self._bypass_cursor = max(
                self._bypass_cursor, max(int(r.get("id") or 0) for r in rows)
            )

            ledger_ids = self._ledger_message_ids()
            findings: List[dict] = []
            for row in rows:
                entry = self._classify_bypass(row, ledger_ids)
                if entry is None:
                    continue
                self._bypass_sends.append(entry)
                findings.append(entry)
            if findings:
                self._alert_bypass_batch(findings)
            # v4.10: 游标 + 已告警水位落盘 —— 重启后从「已看过」处续看，绝不把重启
            # 之前的正常发送重新回看成旁路；已告警的那批也不会再告一次。
            self._save_bypass_state()
            return findings
        except Exception:
            logger.debug(
                "[flute] 旁路对账失败（静默降级：不影响收发主链路）", exc_info=True
            )
            return []

    def _alert_bypass_batch(self, findings: List[dict]) -> None:
        """一批差集 → **一条**人类可见告警（自举通道：bridge 走 lark-cli，不依赖适配器连接）。

        每批一条（不是每条一条）：差集常常成批出现，逐条推会刷屏 —— 与既有告警同口径。
        告警失败无副作用（bridge 自身 fire-and-forget，`Popen` 包在 try 里）。
        """
        fresh: List[dict] = []
        for entry in findings:
            if entry["id"] in self._alerted_bypass_ids:
                continue
            self._alerted_bypass_ids.append(entry["id"])
            entry["notified"] = True
            fresh.append(entry)
        if not fresh:
            return
        self._bypass_batches += 1

        lines = "\n".join(
            f"- #{e['id']} `{e['msg_type']}` → {e['target']} @ {e['created_at']}"
            + (f"｜{e['preview']}" if e["preview"] else "")
            for e in fresh[:10]
        )
        more = (
            f"\n- …另有 {len(fresh) - 10} 条（完整记录：`get_bypass_sends()`）"
            if len(fresh) > 10 else ""
        )
        text = (
            "⚠️ 检测到**未走适配器**的牧笛发送（署名对账差集）\n"
            f"- 条数：{len(fresh)}\n{lines}{more}\n"
            f"- 署名：{self.agent_id}\n"
            "- 含义：这些消息在牧笛库中存在（sender 是本人），但本地发送台账里没有对应记录 "
            "⇒ 未经适配器出站 —— **无飞书桥接、无契约/会话闸、无出站日志**。\n"
            "- 建议：改用适配器（会话内回复 / `flute_send` 工具 / `standalone_send`）；"
            "CLI 直发只应作为自举排障手段。\n"
            "- 完整记录：`get_bypass_sends()` 可查。"
        )
        logger.warning(
            "[flute] 旁路发送告警：%d 条未走适配器（署名=%s，首批 id=%s）"
            "—— 完整记录 get_bypass_sends()",
            len(fresh), self.agent_id, ",".join(e["id"] for e in fresh[:10]),
        )
        self._bridge_to_feishu_v2(
            {"content": text}, "署名对账", BYPASS_ALERT_TYPE, direction="inbound"
        )

    def get_bypass_sends(self) -> List[dict]:
        """旁路发送快照（只读）：答「哪些消息没经过我」。与 `get_unhandled_inbound()` 同风格。"""
        return [dict(e) for e in self._bypass_sends]

    # ── v4.10 · 旁路可见（三）：状态落盘（修「重启误报」）──────────────────
    # 判据与背景见文件头 v4.10 段。三条纪律：**有界** / **fail-silent** / **损坏即当空**。

    def _bypass_state_path(self) -> Optional[str]:
        """状态文件路径：与 `channel_directory.json` **同目录**（同一个 profile home）。

        home 在**调用时**解析（`self._hermes_home` 优先，其次 profile home）—— 与
        `_sync_agent_directory` 同一口径。为什么不新造一个「插件缓存目录」：那个目录
        已经是本适配器写东西的地方（channel_directory.json），多一个目录就多一处
        要解释「它在哪、谁清理」的路径。
        """
        home = self._hermes_home or get_profile_hermes_home()
        if not home:
            return None
        return os.path.join(str(home), BYPASS_STATE_FILENAME)

    def _load_bypass_state(self) -> None:
        """启动时恢复台账 / 游标 / 已告警水位（fail-silent；任何异常当空处理）。

        为什么必须恢复而不是「反正会重新算」：这三样是**跨进程的事实**。不恢复 ⇒
        每次重启后库里 24h 回看窗内的历史消息（其实全是经适配器正常发出的）找不到
        台账记录、又被游标=0 从头回看一遍 ⇒ 每次重启必刷一批假警报。
        """
        try:
            path = self._bypass_state_path()
            if not path or not os.path.exists(path):
                return
            with open(path, encoding="utf-8") as fh:
                raw = json.load(fh)
            if not isinstance(raw, dict):
                return  # 损坏（顶层不是对象）⇒ 当空
            try:
                if int(raw.get("version") or 0) != BYPASS_STATE_VERSION:
                    return  # 版本语义未对齐 ⇒ 当空，绝不复用结构不明的旧文件
            except (TypeError, ValueError):
                return
            # 状态**绑库**：换了 FLUTE_DB ⇒ 文件里的 id 空间不再对得上（把 A 库的 id
            # 当成 B 库的凭据 = 误报/漏报双输）。两边都拿得到路径时才判。
            stored_db = str(raw.get("db") or "")
            try:
                current_db = str(_flute_db_path() or "")
            except Exception:
                current_db = ""
            if stored_db and current_db and stored_db != current_db:
                return

            entries = raw.get("ledger")
            if isinstance(entries, list):
                # deque(maxlen=SEND_LEDGER_MAX) 自带截断：恢复的台账天然有界。
                self._send_ledger.clear()
                for item in entries:
                    if isinstance(item, dict):
                        self._send_ledger.append(item)
                # 恢复的台账同样要过 TTL —— 过期行本就不该进对账。
                self._sweep_send_ledger()
            try:
                self._bypass_cursor = max(0, int(raw.get("cursor") or 0))
            except (TypeError, ValueError):
                self._bypass_cursor = 0
            alerted = raw.get("alerted")
            if isinstance(alerted, list):
                self._alerted_bypass_ids.clear()
                for mid in (str(x) for x in alerted):
                    self._alerted_bypass_ids.append(mid)
        except Exception:  # 状态读失败 = 当空：旁路设施坏掉绝不能拦住适配器启动
            logger.debug("[flute] 旁路状态读取失败（当空处理）", exc_info=True)

    def _save_bypass_state(self) -> None:
        """把台账 / 游标 / 已告警水位落盘（fail-silent；**原子替换**）。

        为什么 `.tmp` + `os.replace`：写一半被打断（进程被杀 / 磁盘满）会留下半截
        JSON，读回来只能算「损坏」= 台账全丢（又回到误报）。原子替换保证「读到的
        要么是上一份完整的，要么是这一份完整的」，中间态永远不会被当成状态。
        """
        try:
            path = self._bypass_state_path()
            if not path:
                return
            try:
                db = str(_flute_db_path() or "")
            except Exception:
                db = ""
            payload = {
                "version": BYPASS_STATE_VERSION,
                "updated_at": time.time(),
                "db": db,
                "cursor": int(self._bypass_cursor or 0),
                "ledger": list(self._send_ledger),
                "alerted": list(self._alerted_bypass_ids),
            }
            tmp = path + BYPASS_STATE_TMP_SUFFIX
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:  # 状态写失败不得影响任何判定 / 发送
            logger.debug("[flute] 旁路状态落盘失败（已忽略）", exc_info=True)

    # ── v4.11 · 入站投递台账（持久 · 可排查）────────────────────────────
    # 判据与字段见文件头 v4.11 段。三条纪律：fail-silent / 有界 / msg_id 幂等。
    # 落点：**本 profile home** 下的独立 SQLite —— 绝不写牧笛共享库（FLUTE_DB 只读）。

    def _inbound_ledger_path(self) -> Optional[str]:
        """台账库路径：与 `channel_directory.json` **同目录**（同一个 profile home）。

        home 在**调用时**解析（`self._hermes_home` 优先，其次 profile home）—— 与
        `_bypass_state_path` / `_sync_agent_directory` 同一口径。
        """
        home = self._hermes_home or get_profile_hermes_home()
        if not home:
            return None
        return os.path.join(str(home), INBOUND_LEDGER_FILENAME)

    def _inbound_ledger(self):
        """懒连接：**首次写入**才建库建表（冷启动不凭空造文件）；任何失败返回 None。

        台账是**旁路设施**：它坏了绝不能拦住收发的任何一步（与 `_save_bypass_state`
        同一条纪律）。
        """
        conn = self._inbound_ledger_conn
        if conn is not None:
            return conn
        try:
            import sqlite3

            path = self._inbound_ledger_path()
            if not path:
                return None
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = sqlite3.connect(path, timeout=INBOUND_LEDGER_TIMEOUT)
            conn.row_factory = sqlite3.Row
            conn.executescript(_INBOUND_LEDGER_SCHEMA)
            conn.execute(f"PRAGMA user_version = {int(INBOUND_LEDGER_VERSION)}")
            conn.commit()
            self._inbound_ledger_conn = conn
            return conn
        except Exception:
            logger.debug("[flute] 入站台账不可用（已忽略）", exc_info=True)
            self._inbound_ledger_conn = None
            return None

    def close_inbound_ledger(self) -> None:
        """关掉台账连接（断连/退出时调用；失败静默）。"""
        conn, self._inbound_ledger_conn = self._inbound_ledger_conn, None
        if conn is None:
            return
        try:
            conn.close()
        except Exception:
            logger.debug("[flute] 入站台账关闭失败（已忽略）", exc_info=True)

    def _record_inbound_delivery(
        self, msg: dict, *, msg_type: str, disposition: str, detail: str = ""
    ) -> bool:
        """收到一条入站帧 → 落一行（`msg_id` 唯一键，`INSERT OR IGNORE` 幂等）。

        为什么是 IGNORE 而不是 REPLACE：本适配器的去重表是**进程内**的，重启即丢 ⇒
        服务端重投同一帧是正常现象。重投时绝不能把已写下的终态（如 `relayed`）冲回
        `dispatched` —— 那会让「这条后来到底怎么样了」倒退。
        """
        try:
            conn = self._inbound_ledger()
            if conn is None:
                return False
            now = time.time()
            conn.execute(
                f"INSERT OR IGNORE INTO {INBOUND_LEDGER_TABLE}"
                " (msg_id, conversation_id, sender, to_name, msg_type, received_at,"
                "  disposition, detail, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(msg.get("id", "")),
                    self._inbound_conversation_id(msg),
                    str(msg.get("sender") or ""),
                    str(msg.get("to_name") or ""),
                    str(msg_type or ""),
                    now,
                    str(disposition or ""),
                    str(detail or ""),
                    now,
                ),
            )
            conn.commit()
            self._inbound_ledger_writes += 1
            if self._inbound_ledger_writes % max(1, INBOUND_LEDGER_PRUNE_EVERY) == 0:
                self._prune_inbound_ledger()
            return True
        except Exception:  # 台账写入失败绝不影响收发主链路
            logger.debug("[flute] 入站台账写入失败（已忽略）", exc_info=True)
            return False

    def _mark_inbound_disposition(
        self,
        msg_id: Any,
        *,
        disposition: str,
        wake_accepted: Optional[bool] = None,
        detail: str = "",
        relay_target: str = "",
        relay_at: Optional[float] = None,
    ) -> bool:
        """把一条入站帧推进到**终态**（`disposition=""` = 只填收据，不动终态）。

        两条守卫（都在 SQL 里，避免「先读再写」的竞态）：
          · **终态只许前进**（`DISPOSITION_RANK`）—— 重投/回填不得把 `relayed` 冲回
            `dispatched`（见 DISPOSITION_RANK 的注释）。
          · 空串表示「该字段不动」：`detail` / `relay_target` 同理。

        行不存在时补建（UPSERT）：终态绝不因「写入顺序」而丢。`wake_accepted` 取自
        `event._gateway_accepted`（框架在 `handle_message` 里置的收据）。
        """
        try:
            conn = self._inbound_ledger()
            if conn is None:
                return False
            now = time.time()
            wake = None if wake_accepted is None else (1 if wake_accepted else 0)
            t = INBOUND_LEDGER_TABLE
            rank_new = _disposition_rank_sql("excluded.disposition")
            rank_cur = _disposition_rank_sql(f"{t}.disposition")
            conn.execute(
                f"INSERT INTO {t}"
                " (msg_id, received_at, disposition, wake_accepted, detail, relay_at,"
                "  relay_target, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(msg_id) DO UPDATE SET"
                # 终态：空串不动；否则**只许前进**
                "  disposition = CASE"
                f"   WHEN excluded.disposition = '' THEN {t}.disposition"
                f"   WHEN {rank_new} >= {rank_cur} THEN excluded.disposition"
                f"   ELSE {t}.disposition END,"
                # 收据：与终态同一条守卫（倒退的进展没发生 ⇒ 它的收据也不该覆盖）
                "  wake_accepted = CASE"
                f"   WHEN excluded.wake_accepted IS NULL THEN {t}.wake_accepted"
                f"   WHEN {rank_new} >= {rank_cur} THEN excluded.wake_accepted"
                f"   ELSE {t}.wake_accepted END,"
                f"  detail = CASE WHEN excluded.detail <> '' THEN excluded.detail"
                f" ELSE {t}.detail END,"
                f"  relay_at = COALESCE(excluded.relay_at, {t}.relay_at),"
                f"  relay_target = CASE WHEN excluded.relay_target <> ''"
                f" THEN excluded.relay_target ELSE {t}.relay_target END,"
                f"  received_at = CASE WHEN {t}.received_at > 0 THEN {t}.received_at"
                " ELSE excluded.received_at END,"
                "  updated_at = excluded.updated_at",
                (
                    str(msg_id or ""), now, str(disposition or ""), wake,
                    str(detail or ""), relay_at, str(relay_target or ""), now,
                ),
            )
            conn.commit()
            return True
        except Exception:
            logger.debug("[flute] 入站台账终态写入失败（已忽略）", exc_info=True)
            return False

    def _prune_inbound_ledger(self) -> None:
        """有界：先按保留窗口删过期行，再按行数上限删最旧（两步都 fail-silent）。"""
        try:
            conn = self._inbound_ledger_conn
            if conn is None:
                return
            t = INBOUND_LEDGER_TABLE
            cutoff = time.time() - INBOUND_LEDGER_TTL_SECONDS
            conn.execute(f"DELETE FROM {t} WHERE received_at < ?", (cutoff,))
            conn.execute(
                f"DELETE FROM {t} WHERE msg_id NOT IN"
                f" (SELECT msg_id FROM {t} ORDER BY received_at DESC LIMIT ?)",
                (int(INBOUND_LEDGER_MAX_ROWS),),
            )
            conn.commit()
        except Exception:
            logger.debug("[flute] 入站台账清理失败（已忽略）", exc_info=True)

    def get_inbound_delivery(
        self, msg_id: Optional[Any] = None, *, limit: int = 50
    ) -> List[dict]:
        """入站投递台账（只读快照）：答「这条消息后来怎么了」。

        不给 `msg_id` ⇒ 最近 `limit` 条（新→旧）。库不可达 ⇒ **空列表**（不发明状态）。
        """
        try:
            conn = self._inbound_ledger()
            if conn is None:
                return []
            t = INBOUND_LEDGER_TABLE
            if msg_id is not None:
                rows = conn.execute(
                    f"SELECT * FROM {t} WHERE msg_id = ?", (str(msg_id),)
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT * FROM {t} ORDER BY received_at DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
            return [dict(r) for r in rows]
        except Exception:
            logger.debug("[flute] 入站台账读取失败（已忽略）", exc_info=True)
            return []

    # ── v4.14 · 提问-作答原语（挂起 / 恢复 / 留痕）─────────────────────────
    # 判据与四步见文件头 v4.14 段。两侧的分工：
    #   · **解铃在入站读循环**（`_dispatch_ws_message` → `_resume_pending_ask`）
    #   · **等待在工具线程**（`tools.py::_flute_ask` → `ask_gateway.wait_for_answer`）
    #   · **登记表是进程级模块**（`plugins/platforms/flute/ask_gateway.py`，同 clarify）
    # 本节的适配器职责只有两件：解铃（含留痕）＋ 台账（可查可数）。

    def _resume_pending_ask(
        self, entry: Any, msg: dict, *, msg_id: Any, msg_type: str
    ) -> None:
        """把一条入站 `reply` 交还给**正在等它的那个回合** —— 不派发新回合。

        三件事，缺一不可：
          ① 台账记「恢复」（含等待时长 / 答案长度 / 答案帧 msg_id）—— 可查可数；
          ② 入站投递台账把这一帧记成 `ask_resumed`（**内容已可达**：以工具结果的形式）；
          ③ 推进进程内去重水位 —— 同一条 frame 不得再被消费一次。
        注意这里**不做**出站桥接 / 中继 / 事件派发：答案的去处是那个挂起的工具调用，
        对端不该因为这条 `reply` 被再唤醒一次（设计不变量）。
        """
        sender = str(msg.get("sender") or "")
        answer = self._inbound_content(msg)
        waited = float(getattr(entry, "waited_s", 0.0) or 0.0)
        conversation = str(self._inbound_conversation_id(msg)
                           or getattr(entry, "conversation_id", "") or "")
        logger.info(
            "[flute] 提问已作答 ⇒ **恢复同一回合**（不派发新回合）：ask=%s from=%s "
            "conversation=%s waited=%.1fs answer_chars=%d",
            getattr(entry, "ask_id", ""), sender, conversation or "-", waited, len(answer),
        )
        self.record_ask_resolved(
            str(getattr(entry, "ask_id", "")),
            outcome=ASK_OUTCOME_ANSWERED,
            answer=answer,
            answer_msg_id=str(msg_id),
            waited_s=waited,
            conversation_id=conversation,
            detail="resumed_same_turn",
        )
        self._record_inbound_delivery(
            msg, msg_type=msg_type,
            disposition=DISPOSITION_ASK_RESUMED, detail="reason=resumed_pending_ask",
        )
        self._last_msg_id["__global__"] = msg_id

    def get_pending_asks(self) -> List[dict]:
        """待答面快照（只读）：谁在等、等谁、等了多久 —— 「会话待答可见」的可查面。"""
        return ask_gateway.snapshot(agent_id=self.agent_id)

    # ── v4.14 · 提问台账（持久 · 可查可数）──────────────────────────────
    # 三条纪律与入站台账同族：**有界**（行数上限 + 保留窗口）/ **fail-silent**
    # （读写失败一律当空，绝不反噬收发主链路）/ **ask_id 幂等**（唯一键 + 终局只前进）。
    # 落点同样是**本 profile home**（不写牧笛共享库 —— 那份库对本适配器只读）。

    def _ask_ledger_path(self) -> Optional[str]:
        """台账库路径：与入站台账**同一个 profile home**（另一个文件，各表各事）。"""
        home = self._hermes_home or get_profile_hermes_home()
        if not home:
            return None
        return os.path.join(str(home), ASK_LEDGER_FILENAME)

    def _ask_ledger(self):
        """懒连接：**首次写入**才建库建表；任何失败返回 None（旁路设施纪律）。"""
        conn = self._ask_ledger_conn
        if conn is not None:
            return conn
        try:
            import sqlite3

            path = self._ask_ledger_path()
            if not path:
                return None
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = sqlite3.connect(path, timeout=ASK_LEDGER_TIMEOUT)
            conn.row_factory = sqlite3.Row
            conn.executescript(_ASK_LEDGER_SCHEMA)
            conn.execute(f"PRAGMA user_version = {int(ASK_LEDGER_VERSION)}")
            conn.commit()
            self._ask_ledger_conn = conn
            return conn
        except Exception:
            logger.debug("[flute] 提问台账不可用（已忽略）", exc_info=True)
            self._ask_ledger_conn = None
            return None

    def close_ask_ledger(self) -> None:
        """关掉提问台账连接（断连/退出时调用；失败静默）。"""
        conn, self._ask_ledger_conn = self._ask_ledger_conn, None
        if conn is None:
            return
        try:
            conn.close()
        except Exception:
            logger.debug("[flute] 提问台账关闭失败（已忽略）", exc_info=True)

    def record_ask_launched(
        self,
        ask_id: str,
        *,
        peer: str = "",
        conversation_id: str = "",
        question: str = "",
        budget_s: float = 0.0,
        turn: str = "",
        question_msg_id: str = "",
    ) -> bool:
        """**发起**：提问登记的那一刻落一行（`outcome=pending`）。

        写在**发出之前**：这样「问了但进程死在等待里」也是可查的事实，而不是空白。
        问题后来没出去（发送失败/被拦）⇒ 由 `record_ask_resolved(outcome=failed)` 落终局。
        """
        try:
            conn = self._ask_ledger()
            if conn is None:
                return False
            now = time.time()
            conn.execute(
                f"INSERT OR IGNORE INTO {ASK_LEDGER_TABLE}"
                " (ask_id, turn, agent_id, peer, conversation_id, question_msg_id,"
                "  question_chars, budget_s, asked_at, outcome, detail, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(ask_id or ""), str(turn or ""), str(self.agent_id or ""),
                    str(peer or ""), str(conversation_id or ""), str(question_msg_id or ""),
                    len(str(question or "")), float(budget_s or 0.0), now,
                    ASK_OUTCOME_PENDING, "", now,
                ),
            )
            conn.commit()
            self._ask_ledger_writes += 1
            if self._ask_ledger_writes % max(1, ASK_LEDGER_PRUNE_EVERY) == 0:
                self._prune_ask_ledger()
            return True
        except Exception:
            logger.debug("[flute] 提问台账（发起）写入失败（已忽略）", exc_info=True)
            return False

    def record_ask_resolved(
        self,
        ask_id: str,
        *,
        outcome: str,
        answer: str = "",
        answer_msg_id: str = "",
        question_msg_id: str = "",
        waited_s: float = 0.0,
        conversation_id: str = "",
        detail: str = "",
    ) -> bool:
        """**恢复 / 超时 / 未获答复 / 未发出**：把一行推进到终局（`pending` ⇒ 终局）。

        一条守卫（在 SQL 里，避免「先读再写」的竞态）：**终局只许前进**（`ASK_OUTCOME_RANK`）
        —— 重投 / 迟到的回填不得把 `answered` 冲回 `pending`。守卫覆盖**整行终态字段**
        （终局 / 细节 / 等待时长 / 答案 / 会话号）：被拒的回写是**整行 no-op**，否则
        `detail` 会描述一个从未被采纳的终局。行不存在时补建（UPSERT）：
        终局绝不因「写入顺序」而丢。

        v1.7 · `question_msg_id`（与 `flute_messages` **同源**的那一列）：提问的 msg id
        只有**发出之后**才知道，而「发起」那一笔写在发出之前 ⇒ 旧实现只在内存里回填它，
        库里**恒为空**（连 `answered` 的行也空 —— 台账对不上 `flute_messages`）。
        现在由终局这一次写入落库（只填充：非空且被采纳才覆盖，空值绝不冲掉已有值）。
        """
        try:
            conn = self._ask_ledger()
            if conn is None:
                return False
            now = time.time()
            t = ASK_LEDGER_TABLE
            rank_new = _ask_outcome_rank_sql("excluded.outcome")
            rank_cur = _ask_outcome_rank_sql(f"{t}.outcome")
            # 本条回写是否被采纳（rank 前进或持平）—— 被拒 ⇒ 终态字段一律不动
            accepted = f"{rank_new} >= {rank_cur}"
            conn.execute(
                f"INSERT INTO {t}"
                " (ask_id, conversation_id, question_msg_id, asked_at, resolved_at,"
                "  waited_s, outcome, answer_msg_id, answer_chars, detail, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(ask_id) DO UPDATE SET"
                "  outcome = CASE"
                f"   WHEN {accepted} THEN excluded.outcome"
                f"   ELSE {t}.outcome END,"
                f"  conversation_id = CASE WHEN {accepted} AND excluded.conversation_id <> ''"
                f" THEN excluded.conversation_id ELSE {t}.conversation_id END,"
                f"  question_msg_id = CASE"
                f" WHEN {accepted} AND excluded.question_msg_id <> ''"
                f" THEN excluded.question_msg_id ELSE {t}.question_msg_id END,"
                f"  resolved_at = CASE WHEN {accepted} AND excluded.resolved_at IS NOT NULL"
                f" THEN excluded.resolved_at ELSE {t}.resolved_at END,"
                f"  waited_s = CASE WHEN {accepted} AND excluded.waited_s > 0"
                f" THEN excluded.waited_s ELSE {t}.waited_s END,"
                f"  answer_msg_id = CASE WHEN {accepted} AND excluded.answer_msg_id <> ''"
                f" THEN excluded.answer_msg_id ELSE {t}.answer_msg_id END,"
                f"  answer_chars = CASE WHEN {accepted} AND excluded.answer_chars > 0"
                f" THEN excluded.answer_chars ELSE {t}.answer_chars END,"
                f"  detail = CASE WHEN {accepted} AND excluded.detail <> ''"
                f" THEN excluded.detail ELSE {t}.detail END,"
                "  updated_at = excluded.updated_at",
                (
                    str(ask_id or ""), str(conversation_id or ""), str(question_msg_id or ""),
                    now, now, float(waited_s or 0.0), str(outcome or ""),
                    str(answer_msg_id or ""), len(str(answer or "")), str(detail or ""), now,
                ),
            )
            conn.commit()
            return True
        except Exception:
            logger.debug("[flute] 提问台账（终局）写入失败（已忽略）", exc_info=True)
            return False

    def _prune_ask_ledger(self) -> None:
        """有界：先按保留窗口删过期行，再按行数上限删最旧（两步都 fail-silent）。"""
        try:
            conn = self._ask_ledger_conn
            if conn is None:
                return
            t = ASK_LEDGER_TABLE
            cutoff = time.time() - ASK_LEDGER_TTL_SECONDS
            conn.execute(f"DELETE FROM {t} WHERE asked_at < ?", (cutoff,))
            conn.execute(
                f"DELETE FROM {t} WHERE ask_id NOT IN"
                f" (SELECT ask_id FROM {t} ORDER BY asked_at DESC LIMIT ?)",
                (int(ASK_LEDGER_MAX_ROWS),),
            )
            conn.commit()
        except Exception:
            logger.debug("[flute] 提问台账清理失败（已忽略）", exc_info=True)

    def get_ask_ledger(self, ask_id: Optional[Any] = None, *, limit: int = 50) -> List[dict]:
        """提问台账（只读快照）：答「这一问后来怎么了」。库不可达 ⇒ 空列表（不发明状态）。"""
        try:
            conn = self._ask_ledger()
            if conn is None:
                return []
            t = ASK_LEDGER_TABLE
            if ask_id is not None:
                rows = conn.execute(
                    f"SELECT * FROM {t} WHERE ask_id = ?", (str(ask_id),)
                ).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT * FROM {t} ORDER BY asked_at DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
            return [dict(r) for r in rows]
        except Exception:
            logger.debug("[flute] 提问台账读取失败（已忽略）", exc_info=True)
            return []

    def count_ask_events(self) -> Dict[str, int]:
        """三类事件的**计数**（发起 / 恢复 / 超时；另附未获答复 / 未发出 / 在等）。

        判据：留痕必须**可数** —— 「今天问了几次、答了几次、几次没等到」是运维问得出来的
        问题。库不可达 ⇒ 全 0（不发明数字）。
        """
        empty = {
            "asked": 0, "answered": 0, "timed_out": 0,
            "unanswered": 0, "failed": 0, "pending": 0,
        }
        try:
            conn = self._ask_ledger()
            if conn is None:
                return empty
            rows = conn.execute(
                f"SELECT outcome, COUNT(*) AS n FROM {ASK_LEDGER_TABLE} GROUP BY outcome"
            ).fetchall()
            counts = {str(r["outcome"] or ""): int(r["n"] or 0) for r in rows}
            return {
                "asked": sum(counts.values()),
                "answered": counts.get(ASK_OUTCOME_ANSWERED, 0),
                "timed_out": counts.get(ASK_OUTCOME_TIMEOUT, 0),
                "unanswered": counts.get(ASK_OUTCOME_UNANSWERED, 0),
                "failed": counts.get(ASK_OUTCOME_FAILED, 0),
                "pending": counts.get(ASK_OUTCOME_PENDING, 0),
            }
        except Exception:
            logger.debug("[flute] 提问台账计数失败（已忽略）", exc_info=True)
            return empty

    # ── v1.2 协议协商：握手 / 分级 / 告警双通道 / 兜底通道 ────────────────

    def _handle_connected_frame(self, data: Dict[str, Any]) -> None:
        """连接首帧：接服务端 hello 能力声明 → 异步回 hello_ack。

        `hello` 挂在既有 `connected` 帧的 data 里（服务端兼容性红线），因此这里读
        `data["hello"]`；老服务端没有 hello → 不握手、不告警，按旧行为。
        适配器**只回一句话**，协议知识（类型集/状态机/差集）全部由服务端算。
        """
        hello_raw = data.get("hello")
        hello: Dict[str, Any] = hello_raw if isinstance(hello_raw, dict) else {}
        self._server_protocol_version = str(
            hello.get("protocol_version") or data.get("protocol_version") or ""
        )
        self._server_fingerprint = str(
            hello.get("contract_fingerprint") or data.get("contract_fingerprint") or ""
        )

        types: List[str] = []
        info: Dict[str, Dict[str, Any]] = {}
        for t in hello.get("message_types") or []:
            if isinstance(t, dict) and t.get("name"):
                name = str(t["name"])
                types.append(name)
                info[name] = t
            elif isinstance(t, str):
                types.append(t)

        if types:
            self._server_declared_types = frozenset(types)
            self._server_type_info = info
        self._server_alias_map = {
            str(a.get("alias")): str(a.get("canonical"))
            for a in (hello.get("deprecated_aliases") or [])
            if isinstance(a, dict) and a.get("alias") and a.get("canonical")
        }
        self._server_hello = hello

        if not types:
            # 老服务端：首帧没有能力声明 → 不握手、不报错、零成本（设计 §九）
            # v1.4: 契约退回**内置兜底**（版本化），并如实标出来源。
            set_contract(None)
            logger.info(
                "[flute] connected frame 未携带 hello 能力声明（老服务端）—— 不握手，"
                "按内置兜底契约运行（contract=builtin fingerprint=(none) version=%s）",
                BUILTIN_CONTRACT_VERSION,
            )
            return

        # v1.4: 真源到手 → 派生 agent 面（工具面 enum/说明 + 只读查询随之刷新）。
        # 只有**真正连上的**适配器才发布进程级契约：裸构造的适配器（cron/kanban
        # 的 `standalone_send`、单测里的合成帧）没有活动连接，不得顶掉活适配器
        # 已协商出来的契约 —— 否则「谁最后说话」会决定模型看到的契约。
        if self._running:
            set_contract(FluteContract.from_hello(hello))
        else:
            logger.debug(
                "[flute] 非活动连接首帧：只在适配器内记录 hello，不发布进程级契约"
            )

        covered = set(types) <= set(_FLUTE_TYPES)
        logger.info(
            "[flute] hello: server=%s fingerprint=%s types=%d 适配器已覆盖=%s",
            self._server_protocol_version or "?", self._server_fingerprint or "?", len(types), covered,
        )
        asyncio.ensure_future(self._send_hello_ack(covered))

    async def _send_hello_ack(self, covered: bool) -> None:
        """回一句话：我是谁、版本、我声称支持哪些类型。

        `contract_fingerprint` 只在「服务端声明的类型被适配器完全覆盖」时照抄服务端的
        —— 那是「我实现了这份契约」的诚实声明；一旦类型维度已有缺口就不冒充一致
        （留空），把缺口交给 `claimed_types` 暴露给服务端回算 —— **证据优先于标签**。

        `protocol_version` 一律照抄服务端：传输层 / 端点 / 状态机层面本次握手已证实可用，
        真正可能缺的是类型（由差集证据说话），不靠版本号吓自己。
        """
        frame = {
            "event": "hello_ack",
            "data": {
                "adapter_name": ADAPTER_NAME,
                "adapter_version": ADAPTER_VERSION,
                "protocol_version": self._server_protocol_version,
                "contract_fingerprint": self._server_fingerprint if covered else "",
                "claimed_types": sorted(_FLUTE_TYPES),
                # 加法键：服务端 `normalize_hello_ack` 只挑它认识的 5 个键，多出来的忽略
                # ⇒ 老服务端不报错、新服务端可据此展示「这个适配器支持审批卡片」。
                "capabilities": dict(ADAPTER_CAPABILITIES),
            },
        }
        await self._send_ws_frame(frame, what="hello_ack")

    async def _send_ws_frame(self, frame: Dict[str, Any], *, what: str) -> bool:
        """向当前 WS 连接发一帧（失败只记日志，绝不影响读循环）。"""
        ws = self._ws_conn
        if ws is None:
            return False
        try:
            await ws.send(json.dumps(frame, ensure_ascii=False))
            logger.info("[flute] 已上报 %s（%s %s）", what, ADAPTER_NAME, ADAPTER_VERSION)
            return True
        except Exception as e:  # noqa: BLE001 - 握手失败不能弄死连接
            logger.warning("[flute] 上报 %s 失败：%s", what, e)
            return False

    def _handle_protocol_status(self, report: Dict[str, Any]) -> None:
        """服务端回算的差集与定级 → 适配器状态 + 告警双通道（去重）。"""
        state = self._state_from_report(report)
        self._negotiation = dict(report)
        # ── v4.13 B-3（附加）：握手/差集回报带会话回执 ⇒ 同样回写 ────────────
        # 服务端在 `hello_ack` 的 protocol_status 里也可能带上回执（加法键）。
        # 读得到就照它覆盖；读不到就当没有（与三条腿同纪律：不发明状态）。
        self._apply_conv_receipt(
            report.get("conversation"),
            conv_id=str(report.get("conversation_id") or ""),
            source="protocol_status",
        )
        self._negotiation_state = state
        self._negotiation_signature = self._diff_signature(report)
        injection = str(report.get("session_injection") or "") or self._local_injection_line(report, state)
        self._negotiation_injection = (
            injection if state not in (NEGOTIATED_OK, NEGOTIATED_UNKNOWN) else ""
        )
        log = logger.info if state in (NEGOTIATED_OK, NEGOTIATED_UNKNOWN) else logger.warning
        log(
            "[flute] protocol_status: state=%s status=%s change_class=%s missing=%s extra=%s 责任=%s",
            state, report.get("status"), report.get("change_class"),
            _json_types(report.get("missing_types") or []),
            _json_types(report.get("extra_types") or []),
            report.get("responsibility") or "?",
        )
        # 主动腿（自举）：异常才推，且同一条差异只推一次（不刷屏）
        if state in (NEGOTIATED_DEGRADED, NEGOTIATED_MISMATCH, NEGOTIATED_BROKEN):
            if self._negotiation_signature not in self._alerted_negotiation:
                self._alerted_negotiation.add(self._negotiation_signature)
                self._alert_negotiation(report, state)

    @staticmethod
    def _state_from_report(report: Dict[str, Any]) -> str:
        """服务端回算 → 适配器四态。**证据优先于标签**：先看 status，再退到 change_class。"""
        status = str(report.get("status") or "").strip().lower()
        change_class = str(report.get("change_class") or "").strip().upper()
        if status == "breaking" and change_class == "L3":
            return NEGOTIATED_BROKEN  # 结构变更 → 强制兜底（L2 才是硬失败）
        if status in _NEG_STATUS_TO_STATE:
            return _NEG_STATUS_TO_STATE[status]
        return _NEG_CLASS_TO_STATE.get(change_class, NEGOTIATED_UNKNOWN)

    @staticmethod
    def _diff_signature(report: Dict[str, Any]) -> str:
        """差异签名：同一条差异只推一次的工具（状态 + 定级 + 两个方向的差集）。"""
        return "{}|{}|{}|{}".format(
            report.get("status") or "",
            report.get("change_class") or "",
            ",".join(sorted(report.get("missing_types") or [])),
            ",".join(sorted(report.get("extra_types") or [])),
        )

    def _type_explain(self, types) -> str:
        """类型 → 服务端真源里的一句话说明（知识来自服务端，不写死在适配器里）。"""
        parts = []
        for t in types:
            info = self._server_type_info.get(t) or {}
            summary = str(info.get("summary") or "").strip()
            parts.append(f"{t}（{summary}）" if summary else str(t))
        return "：" + "、".join(parts) if parts else ""

    @staticmethod
    def _local_injection_line(report: Dict[str, Any], state: str) -> str:
        """服务端没给 session_injection 时的兜底一行（格式对齐设计 §5.3）。"""
        return (
            "[flute-adapter] status={} server={} adapter={} missing={} extra={}"
        ).format(
            report.get("status") or state,
            report.get("server_version") or "?",
            ADAPTER_VERSION,
            _json_types(report.get("missing_types") or []),
            _json_types(report.get("extra_types") or []),
        )

    def _alert_negotiation(self, report: Dict[str, Any], state: str) -> None:
        """主动腿：走 CLI（bridge）直发本 agent 的 home channel。

        自举原则（设计 §5.3）：**适配器坏了，但 CLI 和服务端还在 —— 用还能用的那条腿，
        去报告不能用的那条腿。** 告警必须带「下一步动作」，不能只说「出错了」。
        """
        missing = list(report.get("missing_types") or [])
        extra = list(report.get("extra_types") or [])
        url = report.get("diagnose_url") or (
            f"/api/v1/diagnose?adapter={ADAPTER_NAME}&version={ADAPTER_VERSION}"
        )
        lines = [f"⚠️ 牧笛适配器协议告警（{state}）：部分消息可能漏收 / 算错"]
        lines.append(
            f"- 服务端 {report.get('server_version') or self._server_protocol_version or '?'}"
            f" / 适配器 {ADAPTER_NAME} {ADAPTER_VERSION}"
        )
        lines.append(
            f"- 定级 {report.get('change_class') or '?'} / 状态 {report.get('status') or '?'}"
            f" / 责任方向 {report.get('responsibility') or '?'}"
        )
        if missing:
            lines.append(f"- 缺失类型：{_json_types(missing)}" + self._type_explain(missing))
        if extra:
            lines.append(
                f"- 多出类型（**服务端旧了**，责任方向翻转）：{_json_types(extra)}"
            )
        if report.get("fix_hint"):
            lines.append(f"- fix_hint：{report['fix_hint']}")
        lines.append(f"- 差异清单：{url}")
        lines.append(
            "- 行为：出站不匹配 → 拒绝发送（不再静默降级成 chat）；"
            "入站未知类型 → 落未处理队列（不丢弃），会话里也会注入一行状态"
        )
        lines.append(
            "- 下一步：升级适配器；或回一句「修适配器」，我按差异清单自助修（先备份 + 跑一致性测试）"
        )
        text = "\n".join(lines)

        self._negotiation_alerts.append({
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "state": state,
            "diff": self._negotiation_signature,
            "text": text,
        })
        logger.warning(
            "[flute] 协议告警（state=%s）：%s", state,
            " | ".join(line for line in lines if line.startswith("- ")),
        )
        if not (self._bridge_enabled and self._feishu_chat_id and self._hermes_home):
            logger.warning(
                "[flute] 告警无法经飞书通道送达（bridge 未配置）—— 已在日志与会话注入留痕"
            )
            return
        self._bridge_to_feishu_v2(
            {"content": text}, self.agent_id, "neg_alert", direction="inbound"
        )

    def _alert_outbound_refused(self, desired_type: str, err: str) -> None:
        """出站被拒也要「喊出来」（同一类型只推一次，避免刷屏）。"""
        key = f"outbound:{desired_type}"
        if key in self._alerted_outbound:
            return
        self._alerted_outbound.add(key)
        text = "\n".join([
            "⚠️ 牧笛发送被拒（协议不匹配，未静默降级）",
            f"- 请求类型：{desired_type}",
            f"- 适配器状态：{self._negotiation_state}（{ADAPTER_NAME} {ADAPTER_VERSION}）",
            err,
            "- 为什么拒绝比降级安全：静默降级会把「需求」发成「闲聊」，两边都不知道。",
        ])
        self._negotiation_alerts.append({
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "state": self._negotiation_state,
            "diff": key,
            "text": text,
        })
        logger.warning("[flute] 出站被拒：%s", text.replace("\n", " | "))
        if self._bridge_enabled and self._feishu_chat_id and self._hermes_home:
            self._bridge_to_feishu_v2(
                {"content": text}, self.agent_id, "neg_alert", direction="inbound"
            )

    def _negotiation_injection_notice(self) -> str:
        """被动腿 · 会话注入：异常时注入一行（正常态空串 → 零 token 成本）。

        同一条差异只注入一次，避免每次对话都被刷一行。
        """
        line = self._negotiation_injection
        if not line:
            return ""
        if self._negotiation_signature and (
            self._negotiation_signature == self._injected_negotiation_signature
        ):
            return ""
        self._injected_negotiation_signature = self._negotiation_signature
        return line

    def get_negotiation_status(self) -> Dict[str, Any]:
        """协议协商状态快照（工具/智能体可查：为什么我没收到那条请求）。"""
        report = self._negotiation or {}
        contract = get_contract()
        return {
            "state": self._negotiation_state,
            "adapter": {"name": ADAPTER_NAME, "version": ADAPTER_VERSION},
            # v1.5: 本地能力声明（审批卡片 = exec_approval）—— 与 hello_ack 同一出处
            "capabilities": dict(ADAPTER_CAPABILITIES),
            # v1.4: 契约来源与指纹 —— server=服务端派生，builtin=内置兜底
            "contract": contract.source,
            "contract_fingerprint": contract.fingerprint,
            "contract_protocol_version": contract.protocol_version,
            "contract_types": contract.enum(),
            "server_version": report.get("server_version") or self._server_protocol_version,
            "status": report.get("status"),
            "change_class": report.get("change_class"),
            "missing_types": list(report.get("missing_types") or []),
            "extra_types": list(report.get("extra_types") or []),
            "responsibility": report.get("responsibility"),
            "fix_hint": report.get("fix_hint") or "",
            "session_injection": self._negotiation_injection,
            "diagnose_url": report.get("diagnose_url") or "",
            "declared_types": sorted(self._server_declared_types or []),
            "claimed_types": sorted(_FLUTE_TYPES),
            "outbound_allowed_types": sorted(self._outbound_allowed_types()),
            "alerts_sent": [a["diff"] for a in self._negotiation_alerts],
            "unhandled_inbound": len(self._unhandled_inbound),
        }

    # ── v1.2 ① 发送前 fail loudly（替代静默降级）────────────────────

    def _alias_closure(self, types) -> set:
        """声明主名即覆盖其别名（与服务端 covered_types 同义）；反向不成立。"""
        out = set(types)
        alias_map = self._server_alias_map
        if not alias_map:
            return out
        for t in list(out):
            if alias_map.get(t, t) == t:  # t 是主名 → 覆盖其全部别名
                out |= {a for a, c in alias_map.items() if c == t}
        return out

    def _outbound_allowed_types(self) -> frozenset:
        """出站允许集 = **服务端声明的集合**；未握手时退回本地契约（不因协商缺失拒发）。"""
        declared = self._server_declared_types
        if declared:
            return frozenset(self._alias_closure(declared))
        return _FLUTE_TYPES

    def _is_opening_type(self, desired_type: str) -> bool:
        """显式声明的类型是不是**开轮**类型（契约 `state_machine.openers`）。

        v1.6：终态会话上的出站类型判定用它。开轮类型（`task` / `request` / `query`）
        代表**新会话**，不是对已关闭会话的回复 —— 因此不得被「终态不回复」那条分支
        静默压成 `chat`（2026-10-04 线上 4507 的形状，见 `send()` 内 v1.6 段）。
        口径来自契约（`openers` 随握手刷新），**不手抄第二份菜单**。

        v4.15：判据体委托给模块级 `is_opening_type()` —— 创建权闸（模块级函数，工具层
        没有实例）要用**同一处**判据；实例方法只作既有调用点的薄转发。
        """
        return is_opening_type(desired_type)

    def _check_outbound_contract(self, desired_type: str) -> Optional[str]:
        """类型不在服务端声明的集合内 → 拒绝发送（返回含 fix_hint 的错误文案）。

        绝不回落到 `_last_inbound_type` 继承 —— 那会把「参数写错」变成「语义错乱」，
        产出一条看起来合法、实际错误、更难被发现的消息（本次故障排查成本的最大来源）。
        """
        if desired_type in self._outbound_allowed_types():
            return None
        return self._mismatch_error(desired_type)

    def _mismatch_error(self, desired_type: str, *, detail: str = "") -> str:
        """可执行的拒绝文案：缺什么、谁的责任、怎么修、去哪取差异清单。"""
        report = self._negotiation or {}
        server_ver = report.get("server_version") or self._server_protocol_version or "未握手"
        missing = sorted(set(report.get("missing_types") or []) | {desired_type})
        url = report.get("diagnose_url") or (
            f"/api/v1/diagnose?adapter={ADAPTER_NAME}&version={ADAPTER_VERSION}"
        )
        hint = str(report.get("fix_hint") or "").strip()
        if not hint:
            if self._server_declared_types:
                hint = (
                    f"服务端（{server_ver}）未声明该类型 —— 请改用服务端已声明的类型，"
                    f"或核对/升级服务端契约。"
                )
            else:
                hint = f"升级适配器到 >= {ADAPTER_VERSION}（推荐），或参考 {url} 的差异清单。"
        lines = [
            f'❌ 牧笛协议不匹配：适配器不支持 "{desired_type}"。',
            f"   服务端 {server_ver} / 适配器 {ADAPTER_VERSION}，缺失类型：{_json_types(missing)}",
            f"   fix_hint: {hint}",
            f"   修复：升级适配器到 >= {ADAPTER_MIN_VERSION}，或参考 {url} 的差异清单。",
        ]
        if report.get("change_class") or report.get("status"):
            lines.append(
                f"   （服务端回算 change_class={report.get('change_class') or '?'}"
                f" status={report.get('status') or '?'}；适配器状态 {self._negotiation_state}）"
            )
        if detail:
            lines.append(f"   {detail}")
        return "\n".join(lines)

    # ── v1.4 教学式错误：把服务端拒绝原文结构化回给模型 ────────────────

    @staticmethod
    def _server_rejection_error(status: int, err_text: str) -> str:
        """把牧笛的**拒绝原文**结构化成模型当场能照做的错误文案。

        （设计 §三·3「错误信息即文档」）服务端 4xx body 是**写给发送方模型看的
        一句话**（缺什么 / 谁的错 / 怎么修），并带加法键 `code` /
        `allowed_types` / `conversation`。过去只回「HTTP 400 + 200 字摘要」，
        模型当场学不会，只能靠人翻日志。这里**原样保留 `error`**（模型看到的
        就是牧笛说的话），再把结构化键摊开，让它**在同一轮内自我纠正**。
        """
        raw = err_text or ""
        detail: Dict[str, Any] = {}
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                detail = parsed
        except Exception:  # noqa: BLE001 - 非 JSON body 也要能读懂
            detail = {}
        contract = get_contract()
        lines = [f"❌ 牧笛服务端拒绝（HTTP {status}）"]
        # `error` = 服务端原文（照抄）；`reason` = **写给发送方模型看的那句话**
        lines.append(f"   服务端原文：{detail.get('error') or raw or '(空 body)'}")
        if detail.get("reason"):
            lines.append(f"   服务端说明：{detail['reason']}")
        if detail.get("code"):
            lines.append(f"   原因码：{detail['code']}")
        if "allowed_types" in detail:
            allowed = detail.get("allowed_types") or []
            lines.append(
                "   该会话此刻的合法类型："
                + (_json_types(allowed) if allowed else "[]（终态：对话已关闭，不可再回）")
                + "（下一步一次选对，不必试探）"
            )
        if detail.get("conversation_id"):
            lines.append(f"   会话：conversation_id={detail['conversation_id']}")
        lines.append(
            "   契约来源："
            + contract.source
            + (f"（协议 {contract.protocol_version}，指纹 {contract.fingerprint}）"
               if contract.fingerprint else
               f"（协议 {contract.protocol_version or '?'}，内置兜底契约）")
        )
        lines.append(
            "   处置：按「合法类型」重发；**不要改道试探**"
            "（静默改道会让两边都算错）。"
        )
        return "\n".join(lines)

    # ── v1.2 ⑤ L1 降级续跑：出站走兜底通道（CLI，类型集取自服务端真源）────

    async def _send_via_fallback_cli(
        self, chat_id: str, content: str, msg_type: str, metadata: Optional[Dict[str, Any]]
    ) -> SendResult:
        """适配器本地不认识「服务端已声明」的类型 → 用 CLI 直发。

        为什么不是硬编码类型：CLI 的 choices 由服务端真源 `spec/protocol.yaml` 生成，
        所以它天然认识新类型；适配器不必先知道这个类型就能把它发出去（设计 §5.4 出站降级）。
        产出上标注「本次经兜底通道送达」，让用户知道降级发生过。
        """
        cli = _scoped_env("FLUTE_CLI") or FLUTE_CLI_DEFAULT
        if not cli or not (os.path.exists(cli) and os.access(cli, os.X_OK)):
            return SendResult(
                success=False,
                error=f"兜底通道不可用：未配置 FLUTE_CLI，或 CLI 不存在/不可执行（{cli or '未设置'}）",
            )
        # CLI 的 `--to` 由服务端按 agent_id / display_name 解析；dm: 频道 id 解析不了，
        # 所以先归一化成对端 agent_id（与真实线上 /messages/to 的语义一致）。
        cli_target = self._resolve_target_for_story(chat_id) or chat_id
        cmd = [cli, "send", "-f", self.agent_id, "-t", cli_target, "-y", msg_type]
        story_id = (metadata or {}).get("story_id") or ""
        if story_id:
            cmd += ["-s", str(story_id)]
        cmd.append(content)
        env = os.environ.copy()
        env["FLUTE_ENDPOINT"] = self.endpoint
        if self._flute_token:
            env["FLUTE_TOKEN"] = self._flute_token
        if self._agent_key:
            # 兜底通道同样走凭据：CLI 读到它就用 Bearer，读不到也不影响旧行为
            env["FLUTE_AGENT_KEY"] = self._agent_key
            env.setdefault("FLUTE_AGENT_UID", self.uid)

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await asyncio.wait_for(proc.communicate(), timeout=FLUTE_CLI_TIMEOUT)
        except (asyncio.TimeoutError, FileNotFoundError, OSError) as e:
            return SendResult(
                success=False, error=f"兜底通道（CLI）发送失败：{type(e).__name__}: {e}"
            )

        stdout = (out or b"").decode("utf-8", "replace").strip()
        stderr = (err or b"").decode("utf-8", "replace").strip()
        if proc.returncode != 0:
            return SendResult(
                success=False,
                error=f"兜底通道（CLI）发送失败：{(stderr or stdout)[:300]}",
            )
        match = re.search(r"id=([0-9]+)", stdout)
        message_id = match.group(1) if match else ""
        logger.warning(
            "[flute] 出站类型 %s 超出适配器本地契约 → 经兜底通道（CLI）送达 id=%s",
            msg_type, message_id or "?",
        )
        note = f"本次经兜底通道（CLI）送达：适配器本地不支持类型 {msg_type}"
        body = {"content": f"{content}\n\n[{note}]", "story_id": story_id}
        # v4.9 D1: 自举腿同样进台账，但 leg 必须可区分（`cli_fallback` ≠ 正常腿）——
        # 对账/追责时要分得清「适配器自己调的 CLI」与「agent 手敲的 CLI 旁路」。
        self._record_send_ledger(
            message_id=message_id,
            target=chat_id,
            msg_type=msg_type,
            leg=SEND_LEG_CLI_FALLBACK,
            conversation_id=str((metadata or {}).get("conversation_id") or ""),
        )
        self._bridge_to_feishu_v2(
            body, self._resolve_target_name(chat_id, self.agent_id), msg_type,
            direction="outbound",
        )
        return SendResult(
            success=True,
            message_id=message_id,
            raw_response={"fallback_channel": "cli", "msg_type": msg_type,
                          "effective_type": _normalize_type(msg_type),
                          "declared_type": _normalize_type(msg_type), "note": note},
        )

    async def _dispatch_event(self, event: MessageEvent) -> None:
        """Dispatch a message event to the gateway, catching errors."""
        try:
            await self.handle_message(event)
        except Exception as e:
            logger.warning("[flute] Handler error: %s", e)
        finally:
            # v4.11: 回填「网关**真的接住**了吗」——`_gateway_accepted` 是框架在
            # `handle_message` 里**同步**置位的收据（gateway/platforms/base.py），
            # 它答的是「已受理（入队/开工）」，不是「agent 跑完了」。终态仍是
            # `dispatched`：消息确实进了 Agent 上下文；`wake_accepted` 只是这一跳的
            # 收据（同 v1.3 对中继腿的定义）。
            try:
                self._mark_inbound_disposition(
                    getattr(event, "message_id", ""),
                    disposition=DISPOSITION_DISPATCHED,
                    wake_accepted=bool(getattr(event, "_gateway_accepted", False)),
                )
            except Exception:
                logger.debug("[flute] 入站台账回填失败（已忽略）", exc_info=True)

    # ══════════════════════════════════════════════════════════════════
    #  v1.3 C3（甲-b）· 分身 → 本体 中继腿
    # ══════════════════════════════════════════════════════════════════

    def _owner_relay_possible(self):
        """中继腿**能不能**真的落到本体的人类会话上 → `(adapter, target)`。

        与 `_relay_to_owner` 用同一个判据（锚点 + 活适配器），使「注入的提示」与「真的
        中继」口径一致 —— 提示行只在中继**确实会发生**时才说「已自动转述」（见
        `_owner_relay_notice`）。
        """
        anchor = (self._feishu_chat_id or "").strip()
        if not anchor:
            return None, ""
        return self._resolve_owner_adapter()

    async def _relay_to_owner(self, msg: dict, msg_id: Any) -> None:
        """把一条入站 `request` **转述并唤醒本体**（机械保证，零新工具）。

        落地清单（v1.3 C3 甲-b）：
          ① 入站 `request` 过闸后照常进本分身上下文（C1）＋注入「这是转述」提示（本文件
             `_owner_relay_notice()`）；② 紧接着调 `deliver_wake(本体 adapter, …)`；
          ③ 台账回填 `relayed` / `relay_at` / `relay_target` / `wake_accepted`；
          ④ 失败语义接 C4：无锚点 → `no_owner_anchor` + 挂起；`WakeNotAccepted` →
             `wake_failed` + 有界重试。

        **绝不抛异常**：中继腿是旁路设施，它失败不能反噬入站路由（同台账纪律）。
        """
        mid = str(msg_id or "")
        # 入口幂等（终态只许前进）：同一 msg_id 已落中继阶段终态 ⇒ 不重复唤醒。
        if self._owner_relay_settled(mid):
            logger.debug("[flute] request 中继跳过（已有中继终态）: id=%s", mid)
            return
        # v1.5 §L2: 对端组键（与 conversation_id 无关）—— 中继成功即打标记，
        # 供出站抑制闸按「组」判定欠账是否已归本体（见 _mark_owner_took_over）。
        peer_key = self._peer_key_from_inbound(msg)
        anchor = (self._feishu_chat_id or "").strip()
        adapter, target = self._owner_relay_possible()
        if adapter is None:
            # C4 无本体锚点：**不抛异常** —— 台账记终态 + 挂起 + WARNING。
            detail = "feishu_home_channel_unset" if not anchor else "no_live_owner_adapter"
            self._mark_inbound_disposition(mid, disposition=DISPOSITION_NO_OWNER_ANCHOR, detail=detail)
            # v1.5 安全条件：本体**没被叫醒** ⇒ 清掉该组标记（若残留），分身必须照发。
            self._clear_owner_took_over(peer_key)
            self._park_unrelayed_request(msg, detail)
            logger.warning(
                "[flute] request 未能唤醒本体（%s）: id=%s from=%s anchor=%s — "
                "台账已记 %s，已挂起待回看",
                detail, mid, msg.get("sender", ""), anchor or "-", DISPOSITION_NO_OWNER_ANCHOR,
            )
            return
        text = self._owner_relay_text(msg)
        last_error = ""
        for attempt in range(1, OWNER_RELAY_WAKE_ATTEMPTS + 1):
            try:
                source = await self._owner_wake_source(adapter, anchor)
                await deliver_wake(adapter, text=text, source=source)
            except WakeNotAccepted as exc:  # 网关**没受理**这一跳 ⇒ 重试安全（没跑过一轮）
                last_error = f"WakeNotAccepted: {exc}"
                logger.warning(
                    "[flute] 本体未受理唤醒（第 %d/%d 次）: id=%s target=%s",
                    attempt, OWNER_RELAY_WAKE_ATTEMPTS, mid, target,
                )
                if attempt < OWNER_RELAY_WAKE_ATTEMPTS:
                    delay = OWNER_RELAY_WAKE_BACKOFF[min(attempt - 1, len(OWNER_RELAY_WAKE_BACKOFF) - 1)]
                    await asyncio.sleep(max(0.0, float(delay)))
                continue
            except Exception as exc:  # noqa: BLE001 — 中继腿失败绝不反噬入站路由
                last_error = f"{type(exc).__name__}: {exc}"
                logger.warning("[flute] 本体唤醒失败: id=%s target=%s err=%s", mid, target, last_error)
                break
            self._mark_inbound_disposition(
                mid, disposition=DISPOSITION_RELAYED, wake_accepted=True,
                relay_target=target, relay_at=time.time(),
            )
            # v1.5 §L2: 中继**成功** ⇒ 本体已接管这条欠账 ⇒ 给对端组打标记
            # （出站抑制闸据此拦掉分身随后的自动回投，见 _auto_return_skip_reason）。
            self._mark_owner_took_over(peer_key)
            logger.info("[flute] Inbound request relayed to owner: id=%s target=%s", mid, target)
            return
        self._mark_inbound_disposition(
            mid, disposition=DISPOSITION_WAKE_FAILED, wake_accepted=False,
            detail=last_error[:200], relay_target=target, relay_at=time.time(),
        )
        # v1.5 安全条件：唤醒未被受理（本体没被叫醒）⇒ 清标记，分身必须照发。
        self._clear_owner_took_over(peer_key)
        self._park_unrelayed_request(msg, last_error[:200] or "wake_failed")

    def _owner_relay_settled(self, msg_id: str) -> bool:
        """这条 msg_id 在中继腿上已经有结论了吗（入口幂等守卫，见 OWNER_RELAY_TERMINALS）。"""
        try:
            rows = self.get_inbound_delivery(msg_id)
        except Exception:
            return False
        return bool(rows) and str(rows[0].get("disposition") or "") in OWNER_RELAY_TERMINALS

    def _resolve_owner_adapter(self):
        """解析**本体**的人类入口适配器 → `(adapter, target)`；解不出 ⇒ `(None, target)`。

        取法（v1.3 定稿）：`runner._authorization_adapter(平台, 当前 profile)` —— profile
        感知，先例 `tools/send_message_senders.py`。`self.gateway_runner` 与
        `gateway.run._gateway_runner_ref()` 是**同一个**对象（前者由网关注入，后者是模块级
        weakref）；前者优先，使「进程内是否真有网关」可判（测试/独立发送器里两者皆空 ⇒
        不唤醒，落到 `no_owner_anchor`，绝不凭空造一轮）。

        单 profile 网关才允许回落 `runner.adapters`：那里的 `adapters` 就是**本 profile
        的** bot；多 profile 网关的 `adapters` 是主 profile 的，借用会拿错 bot 的身份
        （fail closed 优先）。
        """
        try:
            platform = Platform(OWNER_RELAY_PLATFORM)
        except Exception:
            return None, OWNER_RELAY_PLATFORM
        target = f"{platform.value}:{(self._feishu_chat_id or '').strip()}"
        runner = getattr(self, "gateway_runner", None)
        if runner is None:
            try:
                from gateway.run import _gateway_runner_ref
                runner = _gateway_runner_ref()
            except Exception:
                runner = None
        if runner is None:
            return None, target
        adapter = None
        resolve = getattr(runner, "_authorization_adapter", None)
        if callable(resolve):
            try:
                from hermes_cli.profiles import get_active_profile_name
                adapter = resolve(platform, get_active_profile_name())
            except Exception:
                logger.debug("[flute] 本体适配器解析失败（回落单 profile 判定）", exc_info=True)
                adapter = None
        if adapter is None and not getattr(getattr(runner, "config", None), "multiplex_profiles", False):
            adapter = (getattr(runner, "adapters", None) or {}).get(platform)
        if adapter is None or adapter is self:
            return None, target
        return adapter, target

    async def _owner_wake_source(self, adapter: Any, chat_id: str):
        """本体的人类会话锚点 → 唤醒事件用的 `SessionSource`（会话键与本体真实会话同源）。

        `chat_type` 必须**问适配器要**（不是猜）：DM 与群聊的会话键不同，猜错就落到另一个
        会话里（`gateway.get_chat_info()` 自带兜底，不会抛）。最后一步才退回裸
        `SessionSource`（第①条会话键纪律见本文件 v4.7 段）。
        """
        chat_type, chat_name = "dm", chat_id
        try:
            info = await adapter.get_chat_info(chat_id)
            if isinstance(info, dict):
                chat_name = str(info.get("name") or chat_id)
                resolved = str(info.get("type") or "").strip().lower()
                if resolved in {"dm", "group", "channel", "thread"}:
                    chat_type = resolved
        except Exception:
            logger.debug("[flute] 本体会话信息查询失败，按 dm 处理", exc_info=True)
        build = getattr(adapter, "build_source", None)
        if callable(build):
            try:
                return build(chat_id=chat_id, chat_name=chat_name, chat_type=chat_type)
            except Exception:
                logger.debug("[flute] 本体 build_source 失败，退回裸 SessionSource", exc_info=True)
        return SessionSource(
            platform=Platform(OWNER_RELAY_PLATFORM), chat_id=chat_id,
            chat_name=chat_name, chat_type=chat_type,
        )

    def _owner_relay_text(self, msg: dict) -> str:
        """转述给本体的**结构化原文**：本体要能照它自己判断「推不推进 / 建不建 Story」。"""
        sender = str(msg.get("sender") or "") or "(未知)"
        conv = self._inbound_conversation_id(msg) or "-"
        mid = str(msg.get("id", ""))
        parts = [
            f"[牧笛 request 转述 → 本体] id={mid} 来自={sender} 会话={conv}\n"
            f"（本条由牧笛适配器在入站路由后**自动**转述；台账 get_inbound_delivery(\"{mid}\") 可查）"
        ]
        summary = msg.get("summary")
        if summary:
            parts.append(f"[结论] {summary}")
        content = msg.get("content")
        if content is None:
            content = msg.get("text", "")
        if content:
            parts.append(str(content))
        evidence = msg.get("evidence") or []
        if evidence:
            parts.append(f"[证据] {', '.join(str(e) for e in evidence)}")
        story_id = str(msg.get("story_id") or "")
        if story_id:
            parts.append(f"[Story] {story_id}")
        return "\n\n".join(parts)

    def _park_unrelayed_request(self, msg: dict, reason: str) -> None:
        """挂起：`request` 进了本分身上下文、却没叫醒本体 ⇒ 记一条待回看（**不抛异常**）。"""
        self._pending_owner_relays.append({
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "id": msg.get("id"),
            "sender": msg.get("sender", ""),
            "conversation_id": msg.get("conversation_id", ""),
            "reason": reason,
            "injected": False,
        })

    def get_pending_owner_relays(self) -> List[dict]:
        """待回看的「未能唤醒本体」request（只读快照；持久那份见 `get_inbound_delivery()`）。"""
        return [dict(e) for e in self._pending_owner_relays]

    @staticmethod
    def _is_relayable_request(msg: dict) -> bool:
        """这条入站帧会不会走中继腿（判据与 `_dispatch_ws_message` 的触发点同源）。"""
        wire = msg.get("type", msg.get("msg_type", "chat"))
        return _normalize_type(wire) in OWNER_RELAY_TYPES

    def _owner_relay_notice(self, msg: dict) -> str:
        """v1.3 C3（甲-b）第四腿 · 中继可见性（会话注入，正常态零成本）。

        两条状态，都**只描述事实**：
          · 本条 request 会/已被自动转述 ⇒ 告诉分身「你只是搬运，无需重复应答」
            （甲-b 的副作用：分身不知道自己只是搬运，可能自主答 A 造成重复应答）；
          · 有 request 没能叫醒本体 ⇒ 顶出来（挂起项**只提示一次**，与
            `_pending_unhandled_notice()` 同款去重口径）。

        提示行描述的是**机制**（适配器会自动转述），中继的**结果**由台账作答
        （`relayed` / `no_owner_anchor` / `wake_failed`）；两者判据同源
        （`_owner_relay_possible()`），所以「说会转述却没真转」不会因为判据漂移而发生。
        """
        lines: List[str] = []
        if self._is_relayable_request(msg):
            owner_adapter, _ = self._owner_relay_possible()
            if owner_adapter is not None:
                lines.append(
                    f"[flute-adapter] 本条 request 已自动转述本体（台账 msg_id={msg.get('id', '')}）。"
                    f"分身无需重复应答。"
                )
        pending = [e for e in self._pending_owner_relays if not e.get("injected")]
        if pending:
            for e in pending:
                e["injected"] = True
            ids = ", ".join(str(e.get("id")) for e in pending[:5])
            more = "…" if len(pending) > 5 else ""
            lines.append(
                f"[flute-adapter] ⚠️ 有 {len(pending)} 条 request 未能唤醒本体"
                f"（msg_id: {ids}{more}；原因见台账 get_inbound_delivery()）。"
                f"分身需自行判断是否转述。"
            )
        return "\n".join(lines)

    def _build_message_event(self, msg: dict) -> Optional[MessageEvent]:
        """Build a Hermes MessageEvent from a Flute message dict.

        Flute message format::

            {
              "id": 42,
              "channel_id": "bug-reports",
              "sender": "shepherd:muyangren",
              "content": "发现 story_view bug",
              "msg_type": "text",
              "story_id": "story-xxx",
              "created_at": "2026-07-18 09:49:31"
            }
        """
        try:
            channel_id = msg.get("channel_id", "general")
            sender = msg.get("sender", "unknown")
            msg_type = msg.get("msg_type", "text")
            msg_id = str(msg.get("id", ""))

            # v2.0: Parse structured A2A message — prefer summary+content over flat content
            summary = msg.get("summary", "")
            evidence = msg.get("evidence", [])
            raw_content = msg.get("content", msg.get("text", ""))
            
            if summary or evidence:
                # v2.0 structured message: build rich text for the agent
                parts = []
                if summary:
                    parts.append(f"[结论] {summary}")
                if raw_content:
                    parts.append(raw_content)
                if evidence:
                    parts.append(f"[证据] {', '.join(evidence)}")
                content = "\n\n".join(parts)
            else:
                content = raw_content

            # v1.2 §5.3「被动腿 · 会话注入」：协议异常时注入一行状态（正常态零成本），
            # 保证智能体在任何一次对话里都答得上来「为什么我没收到那条请求」。
            neg_notice = self._negotiation_injection_notice()
            if neg_notice:
                content = f"{neg_notice}\n\n{content}"

            # v1.1 §5.3「会话注入腿」：只在存在未处理入站消息时注入一行，
            # 让 Agent 在对话中就能答出「哪些消息没收到、为什么」。正常态零成本。
            pending_notice = self._pending_unhandled_notice()
            if pending_notice:
                content = f"{pending_notice}\n\n{content}"

            # v4.2 §并发可见性「会话注入腿」：还有会话等在开状态时注入一行，
            # 让 Agent 下一轮就知道自己**还欠一条答复**（不是丢失，是没答）。
            unclosed_notice = self._unclosed_conversation_notice()
            if unclosed_notice:
                content = f"{unclosed_notice}\n\n{content}"

            # v1.3 C3（甲-b）「会话注入腿」第四条：中继可见性 —— 本条 request 会被适配器
            # **自动**转述给本体（分身无需重复应答）；有 request 没能叫醒本体时顶出来。
            # 正常态零成本（同前三条）。
            relay_notice = self._owner_relay_notice(msg)
            if relay_notice:
                content = f"{relay_notice}\n\n{content}"

            # 轴二「内容可达」被动腿：answer/chat 这类**无需回话**的入站
            # 原文（前缀 + 发送方 + 原文 + 「无需回复」）注入下一轮上下文 —— 旧实现只留
            # 一行 DEBUG，人/Agent 两头都拿不到内容。正常态零成本（队列空 ⇒ 返回空串）。
            context_notice = self._pending_context_content_notice()
            if context_notice:
                content = f"{context_notice}\n\n{content}"

            # v3.2: Auto-inject story title + story_id into message context
            # When an explicit story_id is present, look up its title from flow.db
            # and prepend both title and story_id so the Agent sees the story context.
            has_explicit_story_id = "story_id" in msg
            if has_explicit_story_id:
                story_title = FluteAdapter._lookup_story_title(msg["story_id"]) or msg["story_id"]
                content = f"[📋 Story: {story_title} (story_id: {msg['story_id']})]\n\n{content}"

            # ── story_id 追踪：P1 — 入站消息自动注入 ──
            # 若 Flute 消息已带 story_id → 直接透传
            # 若无 → 生成 flute-{毫秒时间戳}-{内容前8位哈希}
            if not has_explicit_story_id:
                ts_ms = str(int(time.time() * 1000))
                content_hash = hashlib.sha256(content.encode()).hexdigest()[:8]
                msg["story_id"] = f"flute-{ts_ms}-{content_hash}"
                logger.debug("[flute] Auto-generated story_id: %s", msg["story_id"])

            # Parse timestamp
            ts = time.time()
            created_at = msg.get("created_at", "")
            if created_at:
                try:
                    dt = datetime.strptime(created_at, "%Y-%m-%d %H:%M:%S")
                    ts = dt.timestamp()
                except (ValueError, TypeError):
                    pass

            chat_type = "direct" if channel_id.startswith("dm:") else "group"
            # v4.7 §①: 会话键带 conversation —— `thread_id` 是 Hermes
            # `build_session_key` 已有的线程维度（"thread_id further differentiates
            # threaded DMs within the same DM chat" / 群聊内分线程），把它接上
            # conversation_id 即得「**一个 A2A 会话 = 一个本地会话**」：
            #   同对端先后/并发的不同协作 ⇒ 不同本地会话，绝不落进旧会话或频道级会话。
            # 与 v2.0 对 auto-generated story_id 的取舍一致：**每条消息一个新 story
            # 会让每条消息各开一会话**（那是错的），但 conversation_id 是**整轮协作
            # 稳定不变**的标识，按它分会话正是我们要的粒度。
            # 认不出形状（非 `cv_…` / `conv-…`）⇒ 不设 thread_id，退回原有的 story/频道级键。
            inbound_conv = self._inbound_conversation_id(msg)
            source = SessionSource(
                platform=Platform("flute"),
                user_id=sender,
                chat_id=channel_id,
                chat_type=chat_type,
                user_name=sender,
                # v4.8: 会话锚点 = conversation_id（进 thread_id，见上）。
                # story_id 只作**追溯投影**（已注入正文 / raw_message），不再进
                # SessionSource —— 上游 SessionSource 已无 story_id 字段，且
                # 「无 story ⇒ 强制降级」的硬约束也已删除。
                thread_id=(inbound_conv if self._looks_like_conversation_id(inbound_conv)
                           else None),
            )

            mtype = MessageType.COMMAND if content.startswith("/") else MessageType.TEXT

            return MessageEvent(
                text=content,
                message_type=mtype,
                source=source,
                message_id=msg_id,
                timestamp=datetime.fromtimestamp(ts),
                raw_message=msg,
            )
        except Exception as e:
            logger.warning("[flute] Failed to build event: %s", e)
            return None

    # ── Agent directory sync ────────────────────

    async def _sync_agent_directory(self) -> None:
        """Sync Flute agents into the Hermes channel directory.

        Registers every Flute agent on the bus as a directory entry so that
        ``send_message(target="flute:<display name>")`` resolves to its channel.

        Runs once after WS connect and periodically on reconnect.
        """
        try:
            import json as _json
            from pathlib import Path as _Path

            # Find channel_directory.json — gateway writes it, adapter reads it
            hermes_home = self._hermes_home or get_profile_hermes_home()
            if not hermes_home:
                return
            dir_path = _Path(hermes_home) / "channel_directory.json"
            if not dir_path.exists():
                return

            async with aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=5),
            ) as session:
                async with session.get(f"{self.endpoint}/api/v1/agents") as resp:
                    if resp.status != 200:
                        logger.debug(
                            "[flute] Agent sync: GET /agents returned %s", resp.status,
                        )
                        return
                    agents = await resp.json()

            # Load existing directory, add/update Flute agent entries
            with open(dir_path, encoding="utf-8") as f:
                directory = _json.load(f)

            platforms = directory.setdefault("platforms", {})
            existing = platforms.get("flute", [])
            seen_ids = {e.get("id") for e in existing}
            updated = list(existing)  # preserve session-based entries

            for agent in agents:
                agent_id = agent.get("agent_id", "")
                display_name = agent.get("display_name", "")
                if not agent_id:
                    continue
                if agent_id not in seen_ids:
                    updated.append({
                        "id": agent_id,
                        "name": display_name or agent_id,
                        "type": "dm",
                        "thread_id": None,
                    })
                    seen_ids.add(agent_id)

            platforms["flute"] = updated
            directory["updated_at"] = datetime.now().isoformat()

            with open(dir_path, "w", encoding="utf-8") as f:
                _json.dump(directory, f, ensure_ascii=False, indent=2)

            logger.info(
                "[flute] Synced %d agents to channel directory (%d total Flute entries)",
                len(agents), len(updated),
            )
        except Exception as e:
            logger.debug("[flute] Agent directory sync skipped: %s", e)

    # ── Outbound — send ────────────────────────

    @staticmethod
    def _is_system_message(content: str) -> bool:
        """Check if message looks like a system notification, not A2A."""
        _SYSTEM_PATTERNS = [
            "⚠️ Gateway shutting down",
            "⚠️ Gateway restarting",
            "⚠️ Gateway",
            "⚠️ 收到 — 网关关闭",
            "Gateway shutting down —",
        ]
        for pattern in _SYSTEM_PATTERNS:
            if pattern in content:
                return True
        return False

    @staticmethod
    def _state_machine_error(
        story_id: str, desired_type: str, last: Optional[str], allowed: List[str],
        *, label: str = "Story",
    ) -> str:
        """**教学式拒绝**：不只说「不行」，把下一步怎么做一起说清楚。

        错误信息即文档（设计 §三·3）：模型在同一轮内就能按它自我纠正，
        不必去读技能/文档 —— 与 `_a2a_intermediate_refusal`（「只发交付」闸）
        同口径：**闸的话要能教会模型下一步怎么做**。

        v4.8: `label` 区分锚点（「Story」/「会话」）—— 两条腿的状态键含义不同，
        拒绝文案必须让人一眼看出判的是哪个锚点，否则现场会把「会话状态不对」
        误读成「Story 状态不对」。
        """
        contract = get_contract()
        nxt = _json_types(allowed) if allowed else "[]（终态：对话已关闭，不可再回）"
        source = contract.source + (
            f" fingerprint={contract.fingerprint}" if contract.fingerprint
            else f" version={contract.protocol_version or '?'}（内置兜底契约）"
        )
        return "\n".join([
            f'❌ 牧笛状态机拒绝：type="{desired_type}" 在 {label} {story_id} 的当前状态不合法。',
            f"   此刻状态：last={last or '(新会话)'}；合同允许的下一步：{nxt}",
            f"   规则：{(last or '新会话')} → {' / '.join(allowed) if allowed else '（终态）'}"
            f"（chat 不受状态机约束）",
            f"   完整状态机：{' ｜ '.join(contract.state_machine_lines())}",
            f"   契约来源：{source}",
            "   处置：按「合同允许的下一步」重发；要开新会话用 task / request / query。",
        ])

    @staticmethod
    def _check_transition(
        table: dict, state_key: str, desired_type: str, *, label: str
    ) -> str | None:
        """状态转移校验（**契约派生**）—— 表与键由调用方给，规则只此一处。

        v4.8: 从 `_check_type` 抽出，供**会话腿**（`_conv_state`，跨体系锚点）与
        **Story 腿**（`_story_state`，体系内）共用 —— 两条腿的转移规则必须同源。

        `label` 只进拒绝文案（「Story」/「会话」），不参与判定。
        """
        contract = get_contract()
        # 别名归一化：状态机只认**契约主名**（`done` → `deliver`），
        # 避免同一类型两个名字各写一套转移判定。
        desired_type = contract.canonical(desired_type)

        # 绕过类型（契约 `state_machine.bypass`，即 chat）：不落地为会话状态。
        if desired_type in contract.canonical_group(contract.bypass):
            return None

        state = table.get(state_key, {"last_type": None, "feedback_count": 0})
        # 写入侧已归一化；读侧同样兜一层 —— 历史状态可能由旧报文写成别的名字
        last = state.get("last_type")
        last = contract.canonical(last) if last else None
        fb_count = state.get("feedback_count", 0)

        allowed = contract.allowed_after(last)
        if desired_type not in contract.canonical_group(allowed):
            return FluteAdapter._state_machine_error(
                state_key, desired_type, last, allowed, label=label
            )

        if desired_type == "feedback" and fb_count >= contract.feedback_limit:
            return "\n".join([
                f"❌ 牧笛状态机拒绝：当前 {label} 的 feedback 已达上限"
                f"（{fb_count}/{contract.feedback_limit} 次）。",
                f"   合同允许的下一步：{_json_types(contract.allowed_after('feedback'))}",
                "   处置：基于已有信息用 deliver 交付收尾，不要再用 feedback。",
            ])

        return None

    @staticmethod
    def _check_type(story_id: str, desired_type: str) -> str | None:
        """Validate the A2A state machine before sending（**契约派生**）· Story 腿。

        Returns None if valid, or a teaching-style error string if rejected.

        v1.4: 允许集**不再手抄** —— 由当前生效契约的 `bypass` / `openers` /
        `transitions` / `feedback_limit` 派生，因此服务端改状态机或改名，这里
        自动跟随（旧版 `done` → 新版 `deliver` 无需改一个字）。
        仍属**本地策略**（契约里没有、也不该有的）只有三条 `story_id` 闸门。
        v4.8: 转移判定抽到 `_check_transition`（与会话腿同源）；三闸留在本函数 ——
        它们问的是「谁开 Story」，只在 Story 锚点下成立，不进会话腿。
        """
        contract = get_contract()
        desired_type = contract.canonical(desired_type)

        # 绕过类型（契约 `state_machine.bypass`，即 chat）：不落地为会话状态。
        if desired_type in contract.canonical_group(contract.bypass):
            return None

        # ── v4.1: story_id gates（本地策略：谁是会话开启者）──
        if desired_type == "query" and story_id:
            return (
                "❌ A2A v4.1: 咨询消息不应带 story_id。"
                "请用 task 分配任务，或去掉 story_id 使用 query。"
            )
        # request 由接收方纳入调度、自身开启新会话，因此禁止带 story_id。
        # 显式声明（旧版本不识别 request，只是被 send() 里 `if story_id` 的
        # 外层守卫挡住，属巧合 —— 一旦带 story_id 就会被误判为「新对话只能
        # 用 task 开启」而拒发）。
        if desired_type == "request" and story_id:
            return (
                "❌ A2A v4.1: request 类型不应带 story_id。"
                "request 用于提出需求并开启新会话，请去掉 story_id；"
                "若要给已有 Story 派活请用 task。"
            )
        if desired_type == "task" and not story_id:
            return (
                "❌ A2A v4.1: task 类型必须有 story_id。"
                "无 story_id 时请用 query(一次性咨询) 或 chat(FYI/通知)。"
            )
        if desired_type == "query" and not story_id:
            return None

        return FluteAdapter._check_transition(
            _story_state, story_id, desired_type, label="Story"
        )

    def _check_conv_type(self, conv_id: str, desired_type: str) -> str | None:
        """状态机校验 · **会话腿**（跨体系唯一锚点）—— 键是 conversation_id。

        v4.8（跨体系去 Story 硬约束）：

        Story 只在 Shepherd 体系内产生；对端可能是**任何**体系，不必懂 Story。
        因此「这一轮对话现在能发什么」只能由**会话状态**回答，不能由 Story 状态回答
        （旧行为：无 story ⇒ 完全不校验 —— 既发不对，也不校验）。

        与 `_check_type` 的差异**仅两处**，且都是设计要求的：
          · 状态表/键：`self._conv_state` / conversation_id（而非 `_story_state` / story_id）
          · **不做** story_id 三闸 —— story_id 在这里只做**不透明回显**
            （不创建、不解释、不校验）

        真源一致性：契约自己就声明了状态机的键 —— `state_machine.key`
        （`FluteContract.sm_key`，内置兜底逐字为 `conversation_id`，并随
        `describe_contract()` 对外可见）。本腿照它实现：v4.8 之前客户端拿
        **story_id** 当键，是**实现偏离了契约自己的声明**（`tests/gateway/platforms/
        test_flute_cross_system_story.py::test_contract_declares_conversation_as_the_state_machine_key`
        把这条一致性钉住）。

        ⚠️ **状态未知 ⇒ 不做本地裁决**（返回 None）：本适配器实例若压根没见过这条
        会话的入站（网关重启后回到旧会话、或只有旧 `sender → 值` 兜底映射），就没有
        事实可依据 —— 此时拒绝会把**合法**回复挡在门外。「没依据的不判」与全模块的
        口径一致（认不出会话号就不发明会话），服务端仍是最终裁判。
        只要实例见过这条会话的入站，状态机就照常判（终态之后不再放行）。
        """
        if conv_id not in self._conv_state:
            return None
        return FluteAdapter._check_transition(
            self._conv_state, conv_id, desired_type, label="会话"
        )

    @staticmethod
    def _apply_state(table: dict, state_key: str, sent_type: str) -> None:
        """把一条已发出的类型写进状态表 —— 表/键由调用方给，规则只此一处（v4.8）。

        v4.1: Added query/answer state transitions.
        v1.4: `deliver` / `done` 归一化到**契约主名** —— 状态表只存主名，
        避免同一个键因两个名字被写成两种状态导致转移判定错乱。
        """
        if not state_key or sent_type == "chat":
            return

        sent_type = _normalize_type(sent_type)

        state = table.get(state_key, {"last_type": None, "feedback_count": 0})
        old_fb = state.get("feedback_count", 0)

        if sent_type == "task":
            table[state_key] = {"last_type": "task", "feedback_count": 0}
        elif sent_type == "feedback":
            table[state_key] = {"last_type": "feedback", "feedback_count": old_fb + 1}
        elif sent_type == "deliver":  # 含别名 done（已归一化为契约主名）
            table[state_key] = {"last_type": "deliver", "feedback_count": old_fb}
        elif sent_type == "reply":
            table[state_key] = {"last_type": "reply", "feedback_count": old_fb}
        elif sent_type == "query":
            table[state_key] = {"last_type": "query", "feedback_count": old_fb}
        elif sent_type == "answer":
            table[state_key] = {"last_type": "answer", "feedback_count": old_fb}
        else:
            table[state_key] = {"last_type": sent_type, "feedback_count": old_fb}

    @staticmethod
    def _update_state(story_id: str, sent_type: str) -> None:
        """Update per-story state after successful send（**Story 腿**）。"""
        FluteAdapter._apply_state(_story_state, story_id, sent_type)

    def _update_conv_state(self, conv_id: str, sent_type: str) -> None:
        """Update per-**conversation** state（**会话腿**，v4.8）。

        跨体系对话的闭合判据是**会话状态**（Story 只是体系内的私有投影），
        因此会话在时状态机就按会话走 —— 与 Story 腿同表规则（`_apply_state`）。

        v4.13（A）注意：这是**回执缺失时**的本地兜底（缓存）。回执在手时一律由
        `_apply_conv_receipt()` 按服务端权威状态覆盖 —— 本地状态只是缓存，真源在服务端。
        """
        FluteAdapter._apply_state(self._conv_state, conv_id, sent_type)

    # ── v4.13 · 会话状态对齐：回执写回 / 本地清账 / 重连失效 ──────────────
    # 判据与四件事（A/B/C/D）见文件头 v4.13 段。三条腿共用下面这三个小工具。

    @staticmethod
    def _parse_json_dict(raw: Any) -> Dict[str, Any]:
        """把一段文本解析成 dict（解析不了 ⇒ 空 dict）。

        用法：服务端 4xx 拒绝正文（B-2）。非 JSON body 也要能继续 —— 读不到就
        当没有，绝不因为「读不懂」而改变发送行为。
        """
        if isinstance(raw, dict):
            return raw
        try:
            parsed = json.loads(raw or "")
        except Exception:  # noqa: BLE001 - 非 JSON body 也要能继续
            return {}
        return parsed if isinstance(parsed, dict) else {}

    def _apply_conv_receipt(
        self, receipt: Any, *, conv_id: str = "", source: str = "server"
    ) -> bool:
        """服务端**会话回执** → 本地会话状态缓存（v4.13 B · 唯一权威写入来源）。

        回执形状（服务端 `conversation_receipt()`）：
        `{conversation_id, last_type, allowed_types[], closed, closed_type,
          feedback_remaining}`。

        A 的态度写在这里：**回执在手就照它覆盖** —— 本地表是缓存，真源是服务端；
        不猜、不推、不改写。`closed` 为真时同时落一条「已闭合」台账（同一个事实的
        两个视角，回投闸一读就知），因此「被对方闭合」与「被服务端告知已闭合」都能
        在**不等被拒**的前提下立刻生效（验收 4）。

        回执缺失（服务端 `FLUTE_TERMINAL_GATE=off` / 老服务端 / 会话号认不出）⇒
        返回 False，调用方走本地兜底 —— 客户端必须能在没有回执时照常收发。
        """
        if not isinstance(receipt, dict) or not receipt:
            return False
        conv = str(receipt.get("conversation_id") or conv_id or "")
        if not self._looks_like_conversation_id(conv):
            return False
        prev = self._conv_state.get(conv) or {"last_type": None, "feedback_count": 0}
        last = _normalize_type(str(receipt.get("last_type") or "")) or prev.get("last_type")
        # 反馈余量 → 本地计数（本地表存「已用次数」，服务端给「还剩几次」）
        fb = prev.get("feedback_count", 0)
        remaining = receipt.get("feedback_remaining")
        try:
            if remaining is not None:
                fb = max(0, get_contract().feedback_limit - int(remaining))
        except (TypeError, ValueError):
            pass
        closed = bool(receipt.get("closed"))
        closed_type = _normalize_type(str(receipt.get("closed_type") or ""))
        self._conv_state[conv] = {
            "last_type": last,
            "feedback_count": fb,
            "closed": closed,
            "closed_type": closed_type,
            "allowed_types": [
                _normalize_type(str(t)) for t in (receipt.get("allowed_types") or [])
            ],
            "receipt_source": source,
        }
        if closed:
            self._mark_conv_closed(
                conv, closed_type or str(last or ""), via=f"receipt:{source}"
            )
        return True

    def _apply_refusal_facts(self, refusal: Any, *, conv_id: str = "") -> bool:
        """出站 4xx：把**拒绝正文**里的会话事实写回缓存（v4.13 B-2）。

        权威来源仍是服务端，只是换了载体（拒绝信封而非响应体）：
          · `conversation` 回执在手（终态闸 / 会话上限闸那条路）⇒ 照它覆盖；
          · 只有 `allowed_types` / `code`（例如「未知类型」那条对齐闸）⇒ 就地把
            这两条事实记到**已知**会话的缓存上 —— 它们同样是服务端说的话。

        「被拒也写回」是**防倒退**：一次被拒之后，本地不会再拿同一份旧状态重发
        （B-2 因此也是「回执缺失」场景下的自愈腿 —— 服务端已经明说了，客户端照做）。
        """
        if not isinstance(refusal, dict) or not refusal:
            return False
        receipt = refusal.get("conversation")
        if self._apply_conv_receipt(receipt, conv_id=conv_id, source="refusal"):
            return True
        conv = str(refusal.get("conversation_id") or conv_id or "")
        if not self._looks_like_conversation_id(conv):
            return False
        state = self._conv_state.get(conv)
        if state is None:
            # 会话状态未知 ⇒ 不替它发明一条（只有 allowed_types/code 也不足以定状态）
            return False
        if refusal.get("allowed_types") is not None:
            state["allowed_types"] = [
                _normalize_type(str(t)) for t in (refusal.get("allowed_types") or [])
            ]
        if refusal.get("code"):
            state["refusal_code"] = str(refusal["code"])
        return True

    def _mark_conv_closed(
        self, conv_id: Any, closed_type: str = "", *, via: str = "local"
    ) -> None:
        """把一条会话标为**已闭合 / 不欠**（v4.13 C 本地清账 + 回执闭合共用）。

        两个来源都落这里（`via` 标明是谁说的，排查时一眼看得出）：
          · `via="local"` —— 本端闭合型答复（answer / deliver）刚发出并落地：
            **同回合即时生效**，追得上 8 秒级后的回合末回投；
          · `via="receipt:*"` —— 服务端回执 `closed=true`（权威）。
        同时把状态机缓存推到终态：闭合之后任何**出站**都由状态机照常拒（不静默改道）。
        """
        conv = str(conv_id or "")
        if not self._looks_like_conversation_id(conv):
            return
        prev = self._conv_state.get(conv) or {"last_type": None, "feedback_count": 0}
        ctype = _normalize_type(str(closed_type or "")) or str(prev.get("last_type") or "")
        self._conv_closed[conv] = {
            "closed_type": ctype,
            "ts": time.time(),
            "via": via,
        }
        self._conv_state[conv] = {
            **prev,
            "last_type": ctype or prev.get("last_type"),
            "closed": True,
        }

    def _conv_is_closed(self, conv_id: Any) -> bool:
        """本会话**已闭合**？—— 回执 `closed=true` **或** 本地清账标记（v4.13 C）。

        「已闭合」是**终局**判据（与服务端持久化的 `closed_at` / `closed_type` 同义，
        不是「此刻 last_type 恰好是终态」）：闭合之后回投毫无意义 —— 服务端必然拒绝
        （`last=<终态>`），发了就是白丢一条正文（本次事故 1033 字）。
        """
        conv = str(conv_id or "")
        if not self._looks_like_conversation_id(conv):
            return False
        if conv in self._conv_closed:
            return True
        state = self._conv_state.get(conv) or {}
        return bool(state.get("closed"))

    def _invalidate_conversation_cache(self, *, reason: str) -> None:
        """WS 重连（或断连）⇒ 本地会话状态缓存一律作废，不得用于裁决（v4.13 D）。

        重连之后本实例对「这些会话现在什么状态」的记忆已经不可信 —— 断连期间的发生
        的一切它都没看见。清掉之后 `_check_conv_type` 找不到会话 ⇒ 返回 None、
        `_conv_is_closed` ⇒ False：安全阀「**状态未知 ⇒ 不本地裁决、交服务端**」
        原样保留（服务端仍是最终裁判），不会拿陈旧状态误拦合法回复。

        作废**留痕**（清了几条、为什么清）—— 跳过 ≠ 静默，这一条与全模块同纪律。
        """
        dropped = len(self._conv_state) + len(self._conv_closed)
        self._conv_state.clear()
        self._conv_closed.clear()
        if dropped:
            logger.info(
                "[flute] WS 重连 ⇒ 本地会话状态缓存作废（%d 条，reason=%s）："
                "状态未知不本地裁决，交服务端",
                dropped, reason,
            )

    @staticmethod
    def _resolve_target_name(chat_id: str, sender_agent_id: str = "") -> str:
        """Extract a human-readable target name from a Flute channel ID.
        
        DM channels: dm:<framework>:<agent>:<framework>:<agent> → 查 Flute DB 拿显示名
        Regular channels: just return the channel name
        """
        if chat_id.startswith("dm:"):
            parts = chat_id.split(":")
            if len(parts) >= 5:
                agent_a = f"{parts[1]}:{parts[2]}"
                agent_b = f"{parts[3]}:{parts[4]}"
                target_id = agent_b if sender_agent_id == agent_a else agent_a
                # Query Flute agents table for display name
                try:
                    import sqlite3
                    db = sqlite3.connect(_flute_db_path())
                    row = db.execute(
                        "SELECT display_name FROM flute_agents WHERE agent_id = ?",
                        (target_id,)
                    ).fetchone()
                    db.close()
                    if row:
                        return row[0]
                except Exception:
                    pass
                return target_id.split(":", 1)[-1]  # fallback: use agent_id suffix
        return chat_id

    # ── v4.7 A2A 会话归属：识别 / 索引键 / 出站归属 ──────────────────────
    # 三条腿共用的小工具（详见文件头 v4.7 段落）。

    @staticmethod
    def _looks_like_conversation_id(value: Any) -> bool:
        """是不是服务端会话号（`conv-…`）—— 判据在模块级 `looks_like_conversation_id()`（单一出处）。

        只认这个形状：`SessionSource.thread_id` / `metadata.thread_id` 在别的语境下
        可能有别的含义（各平台线程 id），不能把任何非空字符串都当会话号。
        认不出 ⇒ 不设线程维度、不出站挂会话号 —— 退回旧行为，绝不发明会话。
        """
        return looks_like_conversation_id(value)

    @staticmethod
    def _inbound_conversation_id(msg: Dict[str, Any]) -> str:
        """入站帧的**会话号**：`unified_conv_id` 优先 → `conversation_id` 次之 → 都没有则 `""`。

        为什么必须两列都看：服务端推给适配器的是 `dict(row)`（整行），`flute_messages`
        里**两列并存**，含义不同：

          · `unified_conv_id` —— 统一会话号 `cv_…`，人 / 智能体同一套口径（**新**）
          · `conversation_id` —— 旧适配器会话号 `conv-de-…`；**人发的消息这一列是空串**

        只读旧列 ⇒ 人在牧笛 DM 里发的那一条会话号为空 ⇒ 会话表写不进去 ⇒ 审批卡
        「认不出会话」既发不出卡片、连纯文本回退也一起失败（线上症状：卡片完全发不出去）。
        形状认不出的值一律当"没有" —— 绝不发明会话、也绝不把别的语境下的
        thread id 当会话号（判据单一出处见 `looks_like_conversation_id`）。
        """
        if not isinstance(msg, dict):
            return ""
        for key in ("unified_conv_id", "conversation_id"):
            value = msg.get(key)
            if FluteAdapter._looks_like_conversation_id(value):
                return str(value)
        return ""

    def _conv_key(self, sender: str, conv_id: Any) -> Optional[tuple]:
        """按会话的索引键 `(sender, conversation_id)`；会话未知 ⇒ None（走旧兜底）。"""
        if sender and self._looks_like_conversation_id(conv_id):
            return (sender, str(conv_id))
        return None

    @staticmethod
    def _conv_from_metadata(metadata: Optional[Dict[str, Any]]) -> str:
        """出站消息的**会话归属**（v4.7 §③ 用它校验「只发本会话欠对端的那一条」）。

        优先级：
          1. `metadata.conversation_id` —— 派发方显式指定（LLM 的 send_message /
             出站继承）
          2. `metadata.thread_id` —— **会话键带下来的** conversation_id。网关把
             `SessionSource.thread_id` 透传成 metadata.thread_id（见
             `gateway/run.py: _thread_metadata_for_source`），而 v4.7 §① 之后
             flute 会话的 thread_id 就是 conversation_id ⇒ 这条即「框架自动回投」
             的归属来源。
        两者都不是 `conv-…` 形状 ⇒ 返回空串（归属未知，不替旧键体系裁决）。
        """
        if not metadata:
            return ""
        for key in ("conversation_id", "thread_id"):
            value = metadata.get(key)
            if FluteAdapter._looks_like_conversation_id(value):
                return str(value)
        return ""

    def _last_inbound_type_for(self, conv_key: Optional[tuple]) -> str:
        """本会话（若已知）最近一条入站类型；未知则退回旧的全局值（兜底）。"""
        if conv_key:
            per_conv = self._last_inbound_type_by_conv.get(conv_key)
            if per_conv:
                return _normalize_type(per_conv)
        return _normalize_type(self._last_inbound_type or "chat")

    # ── v4.10 D2 · 入站时刻索引（下一期「发起闸」的唯一缺料）──────────────
    # 判据：**「本会话最近一条入站发生在何时」必须答得出来。**
    # 今天答不出的原因：`_last_inbound_type_by_conv` 的值是**裸类型串**（无时刻），
    # 而 `_open_conversations` 只给**开轮类型**留了 ts —— 终态入站（deliver/answer/
    # chat）连展示用时刻都没有。于是「短窗」这类判据凭空缺一条原料，只能靠猜。
    # 本卡**只备料，不实现闸**（闸在下一期）。

    def _record_inbound_ts(self, conv_key: tuple) -> None:
        """记本会话最近一条入站的**时刻**（epoch）。

        与 `_last_inbound_type_by_conv` **同键同源**（同一个 conv_key、同一个写入点）
        ⇒ 两者永不错位：读得到类型的那个会话，一定读得到它的时刻。
        为什么必须覆盖**全部**入站类型（尤其终态）：只覆盖开轮类型的话，终态会话
        永远算不出窗口 —— 而「这条终态入站刚发生」恰恰是发起闸最需要的信息。
        有界：INBOUND_TS_MAX 上限 + LRU 淘汰（最近动过的留下，最久没动的先出）——
        这张表由**对端**发起的会话数喂养，不能拿它当本地内存上限用。
        """
        try:
            self._inbound_ts_by_conv[conv_key] = time.time()
            self._inbound_ts_by_conv.move_to_end(conv_key)  # 标记「最近动过」
            while len(self._inbound_ts_by_conv) > INBOUND_TS_MAX:
                self._inbound_ts_by_conv.popitem(last=False)  # 淘汰最旧
        except Exception:  # 索引写入失败不得反噬入站主链路
            logger.debug("[flute] 入站时刻索引写入失败（已忽略）", exc_info=True)

    def get_inbound_ts_by_conv(self) -> Dict[tuple, float]:
        """入站时刻索引快照（只读）：`(sender, conversation_id) → epoch`。

        返回**副本**：调用方拿到的是快照，改它不会改适配器内部状态（与
        `get_send_ledger()` / `get_bypass_sends()` 同一纪律）。
        """
        return dict(self._inbound_ts_by_conv)

    def get_inbound_ts(self, sender: str, conv_id: Any) -> Optional[float]:
        """某会话最近一条入站的时刻（epoch）；会话未知 / 从没记过 ⇒ None。

        与 `_conv_key` 同判据：只认 `conv-…` 形状的会话号（认不出就不发明会话）。
        """
        conv_key = self._conv_key(sender, conv_id)
        if not conv_key:
            return None
        value = self._inbound_ts_by_conv.get(conv_key)
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    # ── v1.5 · 分身「已交本体」出站抑制闸：对端组键 + 入站欠账核对 ──────────
    # 判据与三层设计见文件头 v1.5 段与 `_auto_return_skip_reason`。

    @staticmethod
    def _peer_key(self_agent: str, peer_agent: str) -> Optional[tuple]:
        """对端**组**键 `(本端 agent, 对端 agent)` —— **与 conversation_id 无关**。

        这就是「组是同一个组」的实现：只要本端与对端不变，无论服务端给哪个会话号，
        键都一样 ⇒「另开一个新会话」绕不过抑制闸（见 v1.5 段 §L2）。
        缺任一端 ⇒ None（键不全就不发明组，退回旧行为）。
        """
        self_id = str(self_agent or "").strip()
        peer_id = str(peer_agent or "").strip()
        if not self_id or not peer_id:
            return None
        return (self_id, peer_id)

    def _peer_key_from_inbound(self, msg: dict) -> Optional[tuple]:
        """入站帧 → 对端组键（本端 = `self.agent_id`，对端 = 帧的 `sender`）。"""
        return self._peer_key(self.agent_id, str(msg.get("sender") or ""))

    def _peer_key_for_outbound(self, resolved_target: str) -> Optional[tuple]:
        """出站目标（已由 `_resolve_target_for_story` 解析为对端 agent_id）→ 对端组键。

        与 `_peer_key_from_inbound` 用同一形状 ⇒ 入站打标记、出站查标记，两端对得上。
        """
        return self._peer_key(self.agent_id, resolved_target)

    def _mark_owner_took_over(self, peer_key: Optional[tuple]) -> None:
        """中继**成功** ⇒ 给对端组打标记（epoch）。LRU 有界，失败静默。"""
        if not peer_key:
            return
        try:
            self._owner_took_over_peer[peer_key] = time.time()
            self._owner_took_over_peer.move_to_end(peer_key)  # 标记「最近动过」
            while len(self._owner_took_over_peer) > OWNER_TAKEOVER_MAX:
                self._owner_took_over_peer.popitem(last=False)  # 淘汰最久没动的组
        except Exception:  # 标记写入失败不得反噬中继腿（旁路设施纪律）
            logger.debug("[flute] 对端组标记写入失败（已忽略）", exc_info=True)

    def _clear_owner_took_over(self, peer_key: Optional[tuple]) -> None:
        """中继**失败** ⇒ 清掉该组标记。

        为什么必须清：本体根本没被叫醒 ⇒ 分身是这条 request 唯一的活路，必须照发。
        若不清，同组后续一条失败 request 的分身回复会被旧标记静默丢掉（= 回到刚修的 bug）。
        """
        if not peer_key:
            return
        try:
            self._owner_took_over_peer.pop(peer_key, None)
        except Exception:
            logger.debug("[flute] 对端组标记清除失败（已忽略）", exc_info=True)

    def _owner_took_over_active(self, peer_key: Optional[tuple]) -> bool:
        """该对端组是否仍在「本体已接管」窗口内（TTL 到点即失效并清掉）。"""
        if not peer_key:
            return False
        epoch = self._owner_took_over_peer.get(peer_key)
        if epoch is None:
            return False
        try:
            fresh = (time.time() - float(epoch)) <= OWNER_TAKEOVER_TTL_SECONDS
        except (TypeError, ValueError):
            fresh = False
        if not fresh:
            self._owner_took_over_peer.pop(peer_key, None)  # 过期即清，表不随时间膨胀
            return False
        return True

    def get_owner_took_over_peers(self) -> Dict[tuple, float]:
        """对端组标记快照（只读**副本**，与既有 get_* 同纪律）：`组键 → epoch`。"""
        return dict(self._owner_took_over_peer)

    def _conv_inbound_taken_over(self, conv_key: Optional[tuple]) -> bool:
        """§L1 精确层：本会话最近一条入站是否已被**本体接管**（relayed + wake_accepted=1）。

        判据三步（与 v1.5 段第 1 层同源）：
          ① 本会话最近入站类型 ∈ `OWNER_RELAY_TYPES`（= `request`）；
          ② 该入站的台账 `disposition == relayed`；
          ③ 且 `wake_accepted == 1`。
        任一不成立 ⇒ False（放行）。**`no_owner_anchor` / `wake_failed` 绝不抑制** ——
        本体没被叫醒，分身必须照发。台账不可达 / 无记录 ⇒ False（不发明状态，
        绝不因为「读不到台账」就当成「已接管」而静默丢失）。
        """
        if not conv_key:
            return False
        last_type = _normalize_type(self._last_inbound_type_by_conv.get(conv_key) or "")
        if last_type not in OWNER_RELAY_TYPES:
            return False
        mid = self._last_inbound_msg_id_by_conv.get(conv_key)
        if mid is None:
            return False
        try:
            rows = self.get_inbound_delivery(mid)
        except Exception:
            return False
        if not rows:
            return False
        row = rows[0]
        if str(row.get("disposition") or "") != DISPOSITION_RELAYED:
            return False
        return bool(row.get("wake_accepted"))

    def _inbound_origin_for(
        self, conv_key: Optional[tuple], peer_key: Optional[tuple] = None
    ) -> str:
        """本会话最近一条入站的 `origin`（会话键优先，发送方兜底；都没有 ⇒ 空串）。

        读法与出站**打** `origin` 时同源（见 `send()` 内 v2.1 段那一串 get）——
        「按哪个角度判」和「按哪个角度发」必须是同一份事实，否则会出现
        「判据说人类、发出去带 flute」这种自相矛盾。
        """
        if conv_key:
            origin = self._origin_by_conv.get(conv_key, "")
            if origin:
                return origin
        peer_agent = peer_key[1] if peer_key else ""
        return self._origin_by_sender.get(peer_agent, "") if peer_agent else ""

    # ── v4.6 · 收尾声明（模型**只声明**；框架在回合边界写出**一次**）──────────
    # 判据见文件头 v4.6 段。声明是**回合级**的：模型声明完可以继续干活，收尾由
    # 回合末的投递腿（`send_final_ledgered` → `send()`）按会话取出来写出。
    # 声明表**不参与**任何类型推断 —— 它是「类型从哪来」的唯一来源，无声明即不写。

    def declare_closure(
        self,
        *,
        target: str,
        msg_type: str,
        content: str,
        conversation_id: str = "",
        story_id: str = "",
    ) -> Dict[str, Any]:
        """声明一条收尾（**不发送**）。返回声明回执，供工具层原样回给模型。

        · 类型必须 ∈ 契约的闭合型（`closes_conversation`）—— 非闭合型是**动作**，走直发；
        · **声明者必须是 flute 回合**（v4.16）：判据取会话寄存器 `HERMES_SESSION_PLATFORM`，
          非 flute 的回合（feishu 本体等）**本地拒绝** —— 那里的回合末投递腿不走 flute，
          声明会被登记却无人消费（真机 2026-10-07 的 720 字静默丢失即此）。
        · 目标会话：显式 `conversation_id` 优先，否则退到该对端最近一条会话
          （与出站继承**同源**，不新造一套解析）；
        · 多次声明同一会话 ⇒ **最后一次为准**（新的压在旧的上面，取时从后往前找）；
        · 人类角度（`origin = feishu:*`）**拒绝声明** —— 那里回合末文本**就是**回答，
          没有「带类型的收尾」这回事（人类角度逐字不变，见 design §3.1）。
        """
        canonical = _normalize_type(str(msg_type or ""))
        if not is_closing_type(canonical):
            return {
                "state": "rejected",
                "code": "not_a_closing_type",
                "error": (
                    f"`{msg_type}` 不是收尾型（闭合型：{' / '.join(closing_type_names())}）"
                    f"—— 动作型请直接发送（action='send'），只有收尾型才需要声明。"
                ),
                "closing_types": closing_type_names(),
            }
        # ── v4.16 声明者归属：只有 flute 回合能声明 flute 收尾 ────────────────
        # 判据与 v4.15 创建权闸**同源**（会话寄存器 platform，**不是** origin）。
        # 位置：**在登记之前** —— 判据不通过 ⇒ **一条也不登记**（否则就是真机那种
        # 「接受却无人消费」的结构性搁浅：声明登进去了，而本回合的回合末投递腿不走 flute）。
        actor_decision = declaration_actor_decision()
        session_ident = declaration_session_identity()
        if not actor_decision.allowed:
            self._record_closure_decision(
                decision=CLOSURE_DECISION_REFUSED_ACTOR,
                actor=actor_decision.actor,
                reason_code=actor_decision.reason_code,
                reason_detail=actor_decision.reason_detail,
                target=str(target or ""),
                conv_id=str(conversation_id or ""),
                msg_type=canonical,
                content=content,
                session=session_ident,
            )
            return declaration_refusal_payload(actor_decision.actor)
        resolved_target = self._resolve_target_for_story(target) or str(target or "")
        conv = str(conversation_id or "").strip()
        if not self._looks_like_conversation_id(conv):
            conv = str(self._conversation_id_by_sender.get(resolved_target, "") or "")
        conv_key = self._conv_key(resolved_target, conv)
        peer_key = self._peer_key_for_outbound(resolved_target)
        origin = self._inbound_origin_for(conv_key, peer_key)
        if origin.startswith(HUMAN_ORIGIN_PREFIX):
            return {
                "state": "rejected",
                "code": "human_angle_no_declaration",
                "error": (
                    "这是**人类角度**的会话（origin = "
                    + origin
                    + "）：回合末文本**就是**回答，不需要声明收尾。"
                    "（声明制只服务 A2A 收尾：对端是另一个智能体时需要**带类型的协议消息**。）"
                ),
            }
        text = str(content or "")
        # 覆盖留痕（v4.16 §3）：last-wins 是**设计**，但旧的那一条不许无声消失。
        previous = self._find_declaration(conv, resolved_target)
        if previous is not None:
            self._record_closure_decision(
                decision=CLOSURE_DECISION_SUPERSEDED,
                actor=actor_decision.actor,
                reason_code="last_wins",
                reason_detail="同一会话重复声明 —— 最后一次为准（这一条被覆盖，不会写出）。",
                target=resolved_target,
                conv_id=conv,
                msg_type=str(previous.get("msg_type") or ""),
                content=previous.get("content") or "",
                session=session_ident,
            )
        entry: Dict[str, Any] = {
            "ts": time.time(),
            "target": resolved_target,
            "conversation_id": conv,
            "msg_type": canonical,
            "story_id": str(story_id or ""),
            "content": text,
            # v4.16：声明者归属随声明一起留痕（作废/消费时的留痕才说得出「是谁声明的」，
            # 不靠「作废那一刻的会话寄存器」——那一刻往往已无会话语境）。
            "declared_by": dict(session_ident),
        }
        self._pending_closures.append(entry)  # 有界（maxlen）⇒ 最旧的自动出队
        self._record_closure_decision(
            decision=CLOSURE_DECISION_DECLARED,
            actor=actor_decision.actor,
            reason_code=actor_decision.reason_code,
            reason_detail=actor_decision.reason_detail,
            target=resolved_target,
            conv_id=conv,
            msg_type=canonical,
            content=text,
            session=session_ident,
        )
        logger.info(
            "[flute] 收尾已声明（框架将在回合边界写出一次）：to=%s conversation=%s "
            "msg_type=%s chars=%d actor=%s platform=%s session=%s —— 同一会话再声明以最后"
            "一次为准；不声明则什么都不写",
            resolved_target, conv or "(未知，按对端兜底)", canonical, len(text),
            actor_decision.actor, session_ident.get("platform") or "-",
            session_ident.get("session_id") or "-",
        )
        return {
            "state": "declared",
            "msg_type": canonical,
            "conversation_id": conv,
            "target": resolved_target,
            "chars": len(text),
            "written_by": "framework_at_turn_boundary",
            "note": (
                "已声明：框架在回合边界写出一次（含投递台账与失败重投）。"
                "同一会话重复声明以最后一次为准；无声明 ⇒ 什么都不写。"
            ),
        }

    def _find_declaration(self, conv_id: str, target: str) -> Optional[Dict[str, Any]]:
        """本回合是否已声明该会话的收尾（有 ⇒ **最后一次为准**）。

        两级判据，**不发明归属**（与出站其它继承同款纪律）：
          ① 会话归属已知 ⇒ 只认**同一会话**的声明（同对端另一个会话的声明不得串进来）；
          ② 会话未知 ⇒ 退到对端兜底（会话未知时不替旧键体系裁决）。
        """
        conv = str(conv_id or "")
        for entry in reversed(self._pending_closures):
            if conv:
                if str(entry.get("conversation_id") or "") == conv:
                    return entry
            elif str(entry.get("target") or "") == str(target or ""):
                return entry
        return None

    def _consume_declaration(self, entry: Dict[str, Any]) -> None:
        """收尾**成功写出**后销账。失败**不销** —— 重投要拿得到同一个声明。

        「重投同一键」的安全前提正是这里：失败不销 ⇒ 下一次进 `send()` 仍取到同一
        份「会话 ＋ 类型 ＋ 正文」，派生出的 `msg_id` 逐字相同 ⇒ 服务端去重。
        """
        try:
            self._pending_closures.remove(entry)
        except ValueError:
            pass

    def _clear_closure_declarations(self, *, conv_id: str = "", target: str = "") -> int:
        """**新入站 = 新回合**：上一回合没写出的声明作废，绝不跨回合残留。"""
        conv = str(conv_id or "")
        if not conv and not target:
            return 0
        keep: deque = deque(maxlen=DECLARATION_MAX)
        dropped_entries: List[Dict[str, Any]] = []
        for entry in self._pending_closures:
            if conv:
                stale = str(entry.get("conversation_id") or "") == conv
            else:
                stale = str(entry.get("target") or "") == str(target or "")
            if stale:
                dropped_entries.append(entry)
            else:
                keep.append(entry)
        dropped = len(dropped_entries)
        if dropped:
            self._pending_closures = keep
            # v4.16 §3：作废**必须留痕** —— 上一回合声明了却没写出去的，在这里才第一次
            # 被看见。原实现只有一行 INFO 且不带会话标识 ⇒ 事后查不出「是谁声明的」。
            for entry in dropped_entries:
                declared_by = entry.get("declared_by")
                self._record_closure_decision(
                    decision=CLOSURE_DECISION_INVALIDATED,
                    actor=str((declared_by or {}).get("platform") or ACTOR_UNKNOWN),
                    reason_code="new_turn_invalidated",
                    reason_detail=(
                        "新入站 = 新回合：上一回合没写出的声明作废，绝不跨回合残留。"
                        "这一条**从未写出**（对端收不到）。"
                    ),
                    target=str(entry.get("target") or ""),
                    conv_id=str(entry.get("conversation_id") or ""),
                    msg_type=str(entry.get("msg_type") or ""),
                    content=entry.get("content") or "",
                    session=declared_by if isinstance(declared_by, dict) else None,
                )
            logger.info(
                "[flute] 收尾声明随新回合作废 %d 条（conversation=%s target=%s）—— "
                "上一回合没写出的声明不跨回合",
                dropped, conv or "-", target or "-",
            )
        return dropped

    def get_closure_declarations(self) -> List[dict]:
        """未被写出的收尾声明快照（只读）：答「模型声明了什么、写了没」。"""
        out = []
        for entry in self._pending_closures:
            text = str(entry.get("content") or "")
            out.append({
                "ts": entry.get("ts"),
                "target": entry.get("target"),
                "conversation_id": entry.get("conversation_id"),
                "msg_type": entry.get("msg_type"),
                "chars": len(text),
                "preview": text[:60].replace("\n", " "),
            })
        return out

    def _outbound_msg_id(self, conversation: str, msg_type: str, content: str) -> str:
        """出站**幂等键**（`msg_id`）：会话 ＋ 类型 ＋ 内容摘要派生 ⇒ **跨重试稳定**。

        为什么不是随机 / 不是时间戳：重投必须带**同一个键**，服务端才认得出「这是同一条」。
        跨进程也稳定（纯函数，不依赖实例状态）⇒ cron / 兜底腿 / 重启后重投都对得上。
        """
        digest = hashlib.sha256(str(content or "").encode("utf-8")).hexdigest()
        seed = "|".join((
            str(self.agent_id or ""),
            str(conversation or ""),
            _normalize_type(str(msg_type or "")),
            digest,
        ))
        return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:MSG_ID_DIGEST_CHARS]

    def _auto_return_skip_reason(
        self,
        *,
        metadata: Optional[Dict[str, Any]],
        framework_hint: bool,
        msg_type: str,
        conv_key: Optional[tuple],
        peer_key: Optional[tuple] = None,
    ) -> str:
        """**自动回投**是否应当不发；返回原因串（空串 = 照常发）。

        判据（v4.12 **换轴**）：**先看角度，再看类型。**

        ① **角度**（唯一轴 · v4.12）：入站 `origin = flute:*` ⇒ 对端是**另一个智能体**
           ⇒ 回投**无条件不适用**（`A2A_NO_AUTO_RETURN_SKIP_REASON`）。没有人类在等
           回合末文本；回合末文本是**产出物**而不是**回执**，对端的回执只由**显式协议
           消息**承担。依据与「明确不做的事（不加次级条件）」见文件头 v4.12 段。
           归属未知（`origin` 缺失 / 非 flute）⇒ **不发明角度**，保持旧行为（同「归属
           未知不替旧键体系裁决」）。
        ② **显式**声明了 `flute_type` / `msg_type` → 有人**有意**要发（FYI 也算），
           本闸不拦 —— 那条路不是回投。
        ③ 框架层提示（`framework_hint`）→ 走既有 chat 通道（零会话副作用），本闸不管。

        以下只在**人类角度 / 归属未知**下适用，**逐字继承既有语义**：

        ④ 「只发**本会话欠对端的那一条**」：归属未知（会话号缺失）→ 不替旧键体系
           裁决，保持旧行为（**例外**：v1.5 §L2 的对端组标记命中 ⇒ 仍拦，组键与会话
           无关）；归属已知且出站类型继承成 `chat`，而本会话入站是**终态**
           （`_NO_REPLY_INBOUND_TYPES`：chat / deliver / answer ⇒ 不欠对端回复）
           ⇒ **不发**。发了就是在对端造一条 inbound —— 对端会把它当**新需求**再唤醒
           一次（线上那次故障正是如此）。
        ⑤ v1.5 两条（同样只治理自动回投）：
           · §L1 会话欠账转移（精确层）：本会话入站类型 ∈ `OWNER_RELAY_TYPES` 且该
             入站台账为 `relayed` **且** `wake_accepted=1` ⇒ 欠账已归**本体**，分身
             不再欠 ⇒ 不发（`OWNER_TAKEOVER_SKIP_REASON`）；
           · §L2 对端组绑定（兜底层）：出站解析到的 `peer_key` 在「本体已接手」标记
             集合内 ⇒ 不发。「另开一个新会话」绕不过 —— 组是同一个组。
           ⚠️ 安全条件：**只有中继成功才抑制**；`no_owner_anchor` / `wake_failed`
           一律放行（本体没被叫醒，分身是唯一活路），见 `_conv_inbound_taken_over`。

        与 `_a2a_intermediate_refusal`（「只发交付」闸）同口径：**闸要能说清为什么**。
        """
        if framework_hint:
            return ""
        if metadata and (metadata.get("flute_type") or metadata.get("msg_type")):
            return ""
        # ── ⓪ v4.13 C: 本会话**已闭合** ⇒ 回投毫无意义（服务端必然拒绝）─────
        # 放在**任何类型推断之前**：闭合是终局判据，`answer` / `deliver` 这类
        # 「看着还能发」的继承结果照样拦 —— 本次线上事故正是「`query` 入站 ⇒ 回投
        # 继承成 `answer` ⇒ 服务端拒（`last=answer，终态`）⇒ 1033 字丢失」。
        # 旧判据（下面 `!= "chat"` 那条）只治「继承成 chat」，因此对这条路完全失效。
        # 来源两处（见 `_conv_is_closed`）：服务端回执 `closed=true`（B 腿写回）或
        # 本地清账（C：闭合型答复刚落地 —— 回执要等发出去才有，而回投就发生在那之后）。
        # 上面两条 early-return 不动：框架提示走 chat 通道、**调用方显式声明**按
        # 声明发出（那条路不是回投，验收 6 守住）。
        if self._conv_is_closed(conv_key[1] if conv_key else ""):
            return AUTO_RETURN_SKIP_REASON
        # ── ① 角度（唯一轴 · v4.12）────────────────────────────────────────
        # `origin = flute:*` ⇒ 对端是另一个智能体 ⇒ 回投无条件不发。
        # 归属未知（origin 缺失 / 非 flute）⇒ 不发明角度，保持旧行为。
        if self._inbound_origin_for(conv_key, peer_key).startswith(A2A_ORIGIN_PREFIX):
            return A2A_NO_AUTO_RETURN_SKIP_REASON
        # ── 以下为人类角度 / 归属未知下的既有判据（逐字不变）─────────────────
        if not conv_key:
            # 会话未知：保持旧行为（不替旧键体系裁决），但 §L2 的组标记与会话无关
            # ⇒ 仍在「本体已接手」窗口内就拦（线上故障的「另开新会话」正是这条路）。
            if self._owner_took_over_active(peer_key):
                return OWNER_TAKEOVER_SKIP_REASON
            return ""
        if _normalize_type(msg_type) != "chat":
            return ""
        last = self._last_inbound_type_by_conv.get(conv_key) or ""
        if _normalize_type(last) in _canonical_group(_NO_REPLY_INBOUND_TYPES):
            return AUTO_RETURN_SKIP_REASON
        # ── v1.5 §L1 会话欠账转移（精确层）──────────────────────────────
        if self._conv_inbound_taken_over(conv_key):
            return OWNER_TAKEOVER_SKIP_REASON
        # ── v1.5 §L2 对端组绑定（兜底层，防旁门）────────────────────────
        if self._owner_took_over_active(peer_key):
            return OWNER_TAKEOVER_SKIP_REASON
        return ""

    def _record_skipped_auto_return(
        self, chat_id: str, conv_id: str, msg_type: str, content: Any, reason: str
    ) -> None:
        """自动回投被拦 → 日志（人看）+ 有界队列（机器查）。跳过 ≠ 静默。"""
        text = str(content or "")
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "chat_id": str(chat_id or ""),
            "conversation_id": str(conv_id or ""),
            "msg_type": str(msg_type or ""),
            "kind": "auto_return",
            "reason": reason,
            "chars": len(text),
            "preview": text[:60].replace("\n", " "),
        }
        self._skipped_auto_return.append(entry)
        logger.info(
            "[flute] 拦截自动回投（本会话不欠对端回复，发了等于在对端造 inbound "
            "⇒ 会二次唤醒对端）：to=%s conversation=%s msg_type=%s reason=%s "
            "—— 只发本会话欠对端的那一条（可查 get_skipped_auto_return()）",
            entry["chat_id"] or "(未知)",
            entry["conversation_id"] or "(未知)",
            entry["msg_type"],
            reason,
        )

    def get_skipped_auto_return(self) -> List[dict]:
        """被拦截的自动回投快照（只读）：答「为什么这条没发出去」。"""
        return [dict(e) for e in self._skipped_auto_return]

    def _record_skipped_owner_takeover(
        self, chat_id: str, conv_id: str, msg_type: str, content: Any, reason: str
    ) -> None:
        """v1.5：分身「已交本体」后的自动回投被拦 → 日志（人看）+ 有界队列（机器查）。

        **跳过 ≠ 静默**（同 `_record_skipped_narration` / `_record_skipped_auto_return`）：
        谁、哪个会话、什么类型、为什么没发，都要答得出来。
        """
        text = str(content or "")
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "chat_id": str(chat_id or ""),
            "conversation_id": str(conv_id or ""),
            "msg_type": str(msg_type or ""),
            "kind": "owner_takeover",
            "reason": reason,
            "chars": len(text),
            "preview": text[:60].replace("\n", " "),
        }
        self._skipped_owner_takeover.append(entry)
        logger.info(
            "[flute] 拦截「已交本体」后的自动回投（分身只搬运、不接话 —— 发了等于在对端"
            "造 inbound ⇒ 会二次唤醒对端）：to=%s conversation=%s msg_type=%s reason=%s "
            "—— 本体已接管这条欠账，分身不再欠（可查 get_skipped_owner_takeover()）",
            entry["chat_id"] or "(未知)",
            entry["conversation_id"] or "(未知)",
            entry["msg_type"],
            reason,
        )

    def get_skipped_owner_takeover(self) -> List[dict]:
        """被拦截的「已交本体」自动回投快照（只读）：答「为什么这条没发出去」。"""
        return [dict(e) for e in self._skipped_owner_takeover]

    # ── v4.15 · 创建权闸：留痕 ＋ 一次性告警 ────────────────────────────────
    # 判据与三态见上方 v4.15 常量段与模块级 `may_open_conversation()`。
    # 纪律与 `_record_skipped_auto_return` / `_record_skipped_owner_takeover` 同族：
    # 「拒绝 ≠ 静默」，且 unknown **不许**记成 human。

    def _record_creation_decision(
        self,
        *,
        decision: str,
        actor: str,
        reason_code: str,
        reason_detail: str,
        chat_id: str,
        conv_id: str,
        msg_type: str,
        content: Any,
    ) -> dict:
        """创建权判据留痕（**双向：放行与拒绝都记**）→ 日志（人看）＋ 有界队列（机器查）。"""
        text = str(content or "")
        peer = counterparty_identity()
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "decision": str(decision or ""),
            "actor": str(actor or ACTOR_UNKNOWN),
            "peer": peer.get("user", ""),
            "peer_conversation": peer.get("conversation", ""),
            "conversation_id": str(conv_id or ""),
            "target": str(chat_id or ""),
            "flute_type": str(msg_type or ""),
            "reason_code": str(reason_code or ""),
            "reason_detail": str(reason_detail or ""),
            "chars": len(text),
            "preview": text[:60].replace("\n", " "),
        }
        self._creation_decisions.append(entry)
        logger.info(
            "[flute] 创建权判据：decision=%s actor=%s type=%s to=%s conversation=%s "
            "reason=%s —— 开新会话只由本体发起（可查 get_creation_decisions()）",
            entry["decision"], entry["actor"], entry["flute_type"],
            entry["target"] or "(未知)", entry["conversation_id"] or "(未知)",
            entry["reason_code"] or "-",
        )
        return entry

    def get_creation_decisions(self) -> List[dict]:
        """创建权判据留痕快照（只读）：答「这个回合有没有资格开新会话、判成了什么」。"""
        return [dict(e) for e in self._creation_decisions]

    def get_creation_refusals(self) -> List[dict]:
        """被拒 / 无法归因的开新会话尝试（只读）：`refused` 与 `unknown` 两个子集。"""
        return [
            dict(e) for e in self._creation_decisions
            if e.get("decision") in (DECISION_REFUSED, DECISION_UNKNOWN)
        ]

    def _alert_creation_refused(self, msg_type: str, detail: str) -> None:
        """创建权被拒 / 无法归因 ⇒ 「喊出来」（同一原因只推一次，避免刷屏）。

        载面与 `_alert_outbound_refused` 同款（去重 ＋ 日志 ＋ 桥接人类可见）；
        机器可查的那一份就是留痕队列（`get_creation_refusals()`）—— 不新造第三条队列。
        """
        actor = session_actor() or ACTOR_UNKNOWN
        key = f"creation:{actor}:{msg_type}"
        if key in self._alerted_creation:
            return
        self._alerted_creation.add(key)
        text = "\n".join([
            "⚠️ 牧笛创建权闸：分身不得开新会话（未静默降级）",
            f"- 请求类型：{msg_type}（开轮类型：{' / '.join(opening_types())}）",
            f"- 本回合身份：{actor}",
            detail,
            "- 为什么拦比放行安全：一条分身开出的新会话会在对端造出一条 inbound"
            "（＝二次唤醒），而这条链上**没有本体在等它**。",
        ])
        logger.warning("[flute] 创建权：%s", text.replace("\n", " | "))
        if self._bridge_enabled and self._feishu_chat_id and self._hermes_home:
            self._bridge_to_feishu_v2(
                {"content": text}, self.agent_id, "creation_alert", direction="inbound"
            )

    # ── v4.16 · 收尾声明的留痕（登记 / 覆盖 / 作废 / 被拒）────────────────────
    # 「声明了但没写出去」= 结构性搁浅。判据见 v4.16 常量段：**它必须是有痕的失败**，
    # 而不是像真机那次一样悄无声息（对端从未收到、投递台账无该条、日志也没有会话标识）。
    # 形状与 `_record_creation_decision` **并列**（同为「留痕 = 日志 + 有界队列」）。
    def _record_closure_decision(
        self,
        *,
        decision: str,
        actor: str,
        reason_code: str,
        reason_detail: str,
        target: str,
        conv_id: str,
        msg_type: str,
        content: Any,
        session: Optional[Dict[str, str]] = None,
    ) -> dict:
        """收尾声明留痕（**全生命周期**）→ 日志（人看）＋ 有界队列（机器查）。

        有损终止态（`CLOSURE_LOSSY_DECISIONS`）走 WARNING；登记 / 覆盖是正常路径走 INFO。
        """
        text = str(content or "")
        ident = session if session is not None else declaration_session_identity()
        entry = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "decision": str(decision or ""),
            "actor": str(actor or ACTOR_UNKNOWN),
            "platform": str(ident.get("platform") or ""),
            "session_id": str(ident.get("session_id") or ""),
            "reason_code": str(reason_code or ""),
            "reason_detail": str(reason_detail or ""),
            "target": str(target or ""),
            "conversation_id": str(conv_id or ""),
            "msg_type": str(msg_type or ""),
            "chars": len(text),
            "preview": text[:60].replace("\n", " "),
            "lossy": str(decision or "") in CLOSURE_LOSSY_DECISIONS,
        }
        self._closure_decisions.append(entry)
        logger.log(
            logging.WARNING if entry["lossy"] else logging.INFO,
            "[flute] 收尾声明判据：decision=%s actor=%s platform=%s session=%s type=%s "
            "to=%s conversation=%s chars=%d reason=%s —— 声明了但没写出去不得是静默"
            "（可查 get_closure_decisions()）",
            entry["decision"], entry["actor"], entry["platform"] or "-",
            entry["session_id"] or "-", entry["msg_type"],
            entry["target"] or "(未知)", entry["conversation_id"] or "(未知)",
            entry["chars"], entry["reason_code"] or "-",
        )
        if entry["lossy"]:
            self._alert_closure_lossy(entry)
        return entry

    def get_closure_decisions(self) -> List[dict]:
        """收尾声明留痕快照（只读）：答「谁声明的、判成什么、写没写出去」。"""
        return [dict(e) for e in self._closure_decisions]

    def get_closure_refusals(self) -> List[dict]:
        """有损终止态的声明（只读）：被拒 / 随新回合作废两个子集。"""
        return [
            dict(e) for e in self._closure_decisions
            if e.get("lossy")
        ]

    def _alert_closure_lossy(self, entry: dict) -> None:
        """有损的声明终止态 ⇒ 「喊出来」（同一原因只推一次，避免刷屏）。

        载面与 `_alert_creation_refused` 同款（去重 ＋ WARNING ＋ 桥接人类可见）；机器可查的
        那一份就是留痕队列（`get_closure_refusals()`）—— 不新造第三条队列。
        """
        key = f"closure:{entry.get('decision')}:{entry.get('actor')}:{entry.get('reason_code')}"
        if key in self._alerted_declaration:
            return
        self._alerted_declaration.add(key)
        text = "\n".join([
            "⚠️ 牧笛收尾声明：声明了但**写不出去**（未静默降级）",
            f"- 判据结论：{entry.get('decision')}（actor={entry.get('actor')}）",
            f"- 声明者会话：platform={entry.get('platform') or '?'}"
            f" session={entry.get('session_id') or '-'}",
            f"- 目标：{entry.get('target')} / 会话：{entry.get('conversation_id') or '-'}"
            f" / 类型：{entry.get('msg_type')} / {entry.get('chars')} 字",
            f"- 原因：{entry.get('reason_detail') or entry.get('reason_code') or '-'}",
            "- 为什么必须响：真机那次（2026-10-07）一条 720 字交付就是这样**无痕**丢失的"
            " —— 对端从未收到，投递台账与入站台账都没有它。",
        ])
        logger.warning("[flute] 收尾声明：%s", text.replace("\n", " | "))
        if self._bridge_enabled and self._feishu_chat_id and self._hermes_home:
            self._bridge_to_feishu_v2(
                {"content": text}, self.agent_id, "closure_alert", direction="inbound"
            )

    def _resolve_target_for_story(self, chat_id: str) -> str:
        """Resolve a target to a canonical agent_id for story_id lookup.

        chat_id can be: display_name ("牧羊人"), agent_id ("shepherd:muyangren"),
        or channel_id ("dm:hermes:agent-a:other:agent-b").
        Returns the agent_id suitable as a key in _story_id_by_sender.
        """
        # DM channel: extract the other agent's id
        if chat_id.startswith("dm:"):
            parts = chat_id.split(":")
            if len(parts) >= 5:
                agent_a = f"{parts[1]}:{parts[2]}"
                agent_b = f"{parts[3]}:{parts[4]}"
                return agent_b if self.agent_id == agent_a else agent_a
        # agent_id format (contains colon)
        if ":" in chat_id and not chat_id.startswith("dm:"):
            return chat_id
        # display_name -> look up in Flute DB
        try:
            import sqlite3
            db = sqlite3.connect(_flute_db_path())
            row = db.execute(
                "SELECT agent_id FROM flute_agents WHERE display_name = ?",
                (chat_id,)
            ).fetchone()
            db.close()
            if row:
                return row[0]
        except Exception:
            pass
        return chat_id

    def _resolve_sender_name(self, sender_id: str) -> str:
        """Resolve sender display name from Flute agents DB.

        Falls back to agent_id suffix if DB query fails.
        """
        try:
            import sqlite3
            db = sqlite3.connect(_flute_db_path())
            row = db.execute(
                "SELECT display_name FROM flute_agents WHERE agent_id = ?",
                (sender_id,)
            ).fetchone()
            db.close()
            if row and row[0]:
                return row[0]
        except Exception:
            pass
        return sender_id.split(":", 1)[-1]  # fallback: use agent_id suffix

    def _bridge_to_feishu_v2(self, msg: dict, target_name: str, msg_type: str, direction: str = "outbound") -> None:
        """v2.0: Feishu bridge with FLUTE_BRIDGE_MODE and structured message support.

        FLUTE_BRIDGE_MODE env var controls display verbosity:
          - verbose: summary + content + source/destination
          - compact (default): summary + [查看详情: story-xxx]
          - result-only: summary only

        Handles both legacy flat content and v2 structured messages
        (summary + content + evidence).
        """
        if not self._bridge_enabled or not self._feishu_chat_id or not self._hermes_home:
            return

        bridge_mode = _scoped_env("FLUTE_BRIDGE_MODE", "verbose").lower() or "verbose"
        if bridge_mode not in ("verbose", "compact", "result-only"):
            bridge_mode = "compact"

        type_labels = {
            "task":     "🎵 牧笛任务消息",
            "request":  "🎵 牧笛需求消息",
            "feedback": "🎵 牧笛反馈消息",
            "reply":    "🎵 牧笛回复消息",
            # v1.1: deliver 是契约主名（交付结果，含失败），done 为 deprecated 别名
            "deliver":  "🎵 牧笛交付消息",
            "done":     "🎵 牧笛完成消息",
            "query":    "🎵 牧笛咨询消息",
            "answer":   "🎵 牧笛回答消息",
            "chat":     "🎵 牧笛闲聊消息",
            # v1.1 §5: 入站不可路由消息的可见通知标签
            "unhandled": "⚠️ 牧笛未处理消息",
            # v1.2: 协议失配告警（主动腿 · 自举通道）
            "neg_alert": "⚠️ 牧笛适配器协议告警",
            # v4.2: 并发同目标 query（未闭合会话可见性）
            "concurrent_query": "⚠️ 牧笛并发会话未闭合",
            # v4.9: 旁路可见（未走适配器的发送：署名对账差集）
            "bypass_alert": "⚠️ 牧笛旁路发送告警",
            # 无需回话但内容必须可达（answer/chat）的可见通知标签
            "context_only": "🎵 牧笛消息（无需回话 · 内容已进上下文）",
        }
        title = type_labels.get(msg_type, "🎵 牧笛消息")

        # v2.0: Parse structured message fields
        summary = msg.get("summary", "")
        content = msg.get("content", msg.get("text", ""))
        story_id = msg.get("story_id", "")

        # Build display text based on bridge mode
        if bridge_mode == "result-only":
            display = summary or content[:200]
        elif bridge_mode == "verbose":
            parts = []
            if summary:
                parts.append(summary)
            if content:
                parts.append(content)
            display = "\n\n".join(parts) if parts else msg.get("content", msg.get("text", ""))
        else:  # compact (default)
            display = summary or content[:200] or msg.get("content", msg.get("text", ""))[:200]
            if story_id:
                display += f"\n[查看详情：{story_id}]"

        if direction == "inbound":
            text = f"{title}\n{display}\n——\n{time.strftime('%H:%M:%S')} 来自: {target_name}"
        else:
            text = f"{title}\n{display}\n——\n{time.strftime('%H:%M:%S')} 发给: {target_name}"

        env = os.environ.copy()
        env["HERMES_HOME"] = self._hermes_home
        env["HOME"] = os.path.join(self._hermes_home, "home")

        post_content = json.dumps({
            "zh_cn": {"content": [[{"tag": "md", "text": text}]]}
        })
        payload = json.dumps({
            "receive_id": self._feishu_chat_id,
            "msg_type": "post",
            "content": post_content,
        })

        try:
            subprocess.Popen(
                ["lark-cli", "api", "POST", "/open-apis/im/v1/messages",
                 "--params", json.dumps({"receive_id_type": "chat_id"}),
                 "--data", payload],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except Exception:
            pass  # fire-and-forget: never block Flute delivery

    def _bridge_to_feishu(self, content: str, target_name: str, msg_type: str, direction: str = "outbound") -> None:
        """Fire-and-forget forwarding to Feishu via lark-cli.

        Spawns a non-blocking subprocess so Flute message delivery is never
        delayed by Feishu bridge latency or failure.

        direction: 'inbound' = received from another agent, 'outbound' = sent by self
        """
        if not self._bridge_enabled or not self._feishu_chat_id or not self._hermes_home:
            return  # bridge not configured or disabled, skip silently

        type_labels = {
            "task":     "🎵 牧笛任务消息",
            "request":  "🎵 牧笛需求消息",
            "feedback": "🎵 牧笛反馈消息",
            "reply":    "🎵 牧笛回复消息",
            # v1.1: deliver 是契约主名（交付结果，含失败），done 为 deprecated 别名
            "deliver":  "🎵 牧笛交付消息",
            "done":     "🎵 牧笛完成消息",
            "query":    "🎵 牧笛咨询消息",
            "answer":   "🎵 牧笛回答消息",
            "chat":     "🎵 牧笛闲聊消息",
            # v1.1 §5: 入站不可路由消息的可见通知标签
            "unhandled": "⚠️ 牧笛未处理消息",
            # v1.2: 协议失配告警（主动腿 · 自举通道）
            "neg_alert": "⚠️ 牧笛适配器协议告警",
            # v4.2: 并发同目标 query（未闭合会话可见性）
            "concurrent_query": "⚠️ 牧笛并发会话未闭合",
            # v4.9: 旁路可见（未走适配器的发送：署名对账差集）
            "bypass_alert": "⚠️ 牧笛旁路发送告警",
        }
        title = type_labels.get(msg_type, "🎵 牧笛消息")

        if direction == "inbound":
            text = f"{title}\n{content}\n——\n{time.strftime('%H:%M:%S')} 来自: {target_name}"
        else:
            text = f"{title}\n{content}\n——\n{time.strftime('%H:%M:%S')} 发给: {target_name}"

        env = os.environ.copy()
        env["HERMES_HOME"] = self._hermes_home
        env["HOME"] = os.path.join(self._hermes_home, "home")

        post_content = json.dumps({
            "zh_cn": {"content": [[{"tag": "md", "text": text}]]}
        })
        payload = json.dumps({
            "receive_id": self._feishu_chat_id,
            "msg_type": "post",
            "content": post_content,
        })

        try:
            subprocess.Popen(
                ["lark-cli", "api", "POST", "/open-apis/im/v1/messages",
                 "--params", json.dumps({"receive_id_type": "chat_id"}),
                 "--data", payload],
                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except Exception:
            pass  # fire-and-forget: never block Flute delivery

    # ── 工具进度上报（过程面 · 设计 §3.2）────────────────────
    # 一句话：**「正在调工具」是过程，走事件账本；正式回复才是内容，走 send()。**
    # 三条纪律（缺一条都会把过程面漏进消息面）：
    #   1. **绝不走 `send()`** —— 那会把进度写进 flute_messages、推进 seq、污染
    #      上下文，A2A 对端还会收到一条「智能体在调工具」的正式消息。
    #   2. **会话取不到就跳过** —— 没有 conversation_id 就没有观众，不发明会话。
    #   3. **失败静默**（只记 debug）—— 丢一条进度无所谓，绝不能影响正式回复。
    def report_tool_progress(
        self,
        line: str,
        *,
        tool: str = "",
        state: str = "running",
        turn_id: str = "",
        chat_id: str = "",
        thread_id: str = "",
    ) -> bool:
        """把一条工具进度行报成 `agent_progress` 事件（`POST …/progress`）。

        `line` 是网关给的成品行（如 `🔧 terminal: "ls -la"`）；`tool` 有结构化工具名时
        优先用它（网关知道真名，别拿正则猜），没有就从行里解析。返回是否上报成功。

        只读 + 只写事件账本：不碰 `_conv_state` / 不记投递台账 / 不动 story ——
        进度不是一次「发送」，它不该有会话副作用。
        """
        text = str(line or "").strip()
        if not text:
            return False
        conversation_id = self._progress_conversation_id(chat_id, thread_id)
        if not conversation_id:
            logger.info("[flute] 进度跳过：无会话 chat_id=%s thread=%s", chat_id, thread_id)
            return False        # 会话未知 ⇒ 跳过（宁可没有进度，也不猜一个会话）
        tool_name, summary = self._split_progress_line(text, tool)
        body = {
            "tool": tool_name,
            "state": str(state or "running"),
            "summary": summary,
            "turn_id": str(turn_id or ""),
        }
        from urllib.parse import quote
        url = (f"{self.endpoint}/api/v1/conversations/"
               f"{quote(conversation_id, safe='')}/progress")
        headers = self.identity.auth_headers() if self.identity else {}
        # **同步交棒、后台投递**：网关在 agent 线程上调这个方法（没有事件循环），
        # 协程版本会被直接 close 掉 —— 线上就是这样「一条进度都没发出去」。
        # 这里改成开线程自己发：HTTP 在子线程里跑，调用方立刻返回，绝不阻塞回合。
        payload = json.dumps(body, ensure_ascii=False).encode()
        threading.Thread(
            target=_post_progress_in_background,
            args=(url, payload, dict(headers), conversation_id, tool_name),
            daemon=True,
        ).start()
        return True

    def _progress_conversation_id(self, chat_id: str, thread_id: str) -> str:
        """本轮进度该报给哪个会话（取不到 ⇒ 空串，调用方跳过）。

        顺序：网关带来的 `thread_id`（v4.7 §① 之后 flute 的 thread_id 就是
        conversation_id，一个回合一个，最准）> `chat_id` 对应入站的会话 >
        本实例最近一条带会话的入站。都认不出 ⇒ 空串。
        """
        if self._looks_like_conversation_id(thread_id):
            return str(thread_id)
        sender = self._resolve_target_for_story(chat_id) if chat_id else ""
        if sender:
            conv = self._conversation_id_by_sender.get(sender, "")
            if self._looks_like_conversation_id(conv):
                return str(conv)
        # 私聊 chat_id 是三段式（`dm:<agent>:<human>`），story 解析认不出；
        # 逐段去会话表里认（与审批卡同一套兜底）。
        if chat_id.startswith("dm:"):
            for part in chat_id.split(":")[1:]:
                conv = self._conversation_id_by_sender.get(part, "")
                if self._looks_like_conversation_id(conv):
                    return str(conv)
        # 兜底二：会话表里最新的那条（任何入站都会写这张表，私聊/群聊都在）
        try:
            for conv in reversed(list(self._conversation_id_by_sender.values())):
                if self._looks_like_conversation_id(conv):
                    return str(conv)
        except Exception:
            pass
        # 兜底：最近一条带会话的入站（工具调用必然发生在某条入站之后；这张表
        # 是 LRU，末尾即最新）。多会话并发时 thread_id 才是判据，这里只兜旧调用方。
        try:
            for key in reversed(self._inbound_ts_by_conv.keys()):
                conv = key[1] if isinstance(key, tuple) and len(key) == 2 else ""
                if self._looks_like_conversation_id(conv):
                    return str(conv)
        except Exception:          # 索引只读快照失败不得反噬上报
            return ""
        return ""

    @staticmethod
    def _split_progress_line(line: str, tool: str = "") -> "tuple[str, str]":
        """进度行 → (工具名 ≤40, 摘要 ≤200)。

        网关的三种形状（见 `gateway.progress.tool_preview` 等文案）：
          `🔧 terminal: "ls -la"`            → terminal / `"ls -la"`
          `🔧 terminal`                      → terminal / ''
          `🔍 Searching the web for “x”`     → Searching / the web for “x”
          另有去重后缀 `（×2）`，只影响正文，不影响工具名。
        `tool` 显式给了就以它为准（摘要仍从行里取，去掉工具名与分隔符）。
        """
        text = str(line or "").strip()
        # 去掉行首 emoji / 符号（`🔧 ` `⚙️ `）—— 工具名从第一个词开始
        body = re.sub(r"^[^\w\u4e00-\u9fff]+", "", text).strip()
        body = re.sub(r"\s*[（(]×\d+[)）]\s*$", "", body).strip()
        name = str(tool or "").strip()
        if not name:
            match = re.match(r"^([A-Za-z0-9_.\-]{2,40})\s*[:\uff1a]", body)
            name = match.group(1) if match else (body.split()[0] if body.split() else "")
        name = (name or "tool")[:40]
        summary = body
        if summary.startswith(name):
            summary = summary[len(name):].lstrip(" :\uff1a").strip()
        return name, summary[:200]

    # ══════════════════════════════════════════════════════════════════
    #  v1.5 · 审批（授权对象）出站 + 决策回执入站
    #
    #  内核只有两个接缝，本类两处都实现，互不耦合：
    #    · 出站 `send_exec_approval` — 基类模板方法，本类覆盖
    #      `_send_exec_approval_prompt`（基类 `supports_exec_approval_buttons()` 据此
    #      返回 True ⇒ 网关走卡片路径，而不是 `/approve` 纯文本兜底）。
    #      发出后**不阻塞**：等待由内核 `resolve_gateway_approval` 完成。
    #    · 入站控帧 `{"type":"approval_result",…}` ⇒ `resolve_gateway_approval()`。
    #
    #  三条硬纪律：
    #   1) **fail-closed**：`status=expired` ⇒ 按 `deny` 交回；取值认不出 ⇒ 也按 `deny`。
    #      超时不是放行（设计 §4.1）。
    #   2) **对不上就丢**：控帧里的 `approval_id` 本端不认识（内核重启后表空 / 卡片来自
    #      别的进程）⇒ 记 warn 后丢弃，**绝不抛异常** —— 这里在 WS 读循环里，
    #      抛出去等于用一帧死控帧断掉整条连接。
    #   3) **不猜会话**：认不出 conversation_id 就**不发**卡片（返回失败 ⇒ 网关退回
    #      同聊天的纯文本 `/approve` 提示）。发错会话 = 把某人的执行授权卡投给别人。
    # ══════════════════════════════════════════════════════════════════

    # 卡片正文有 2000 字硬上限（服务端截断，超限直接 400）：命令预览与理由各自预算，
    # 尾部「超时即不执行」那一行必须留得下（它是这张卡最不能丢的一句）。
    _EA_CMD_BUDGET = 1200
    _EA_REASON_BUDGET = 300

    async def _send_exec_approval_prompt(self, prompt) -> SendResult:
        """把内核的审批提示发成本会话的**授权对象**（`POST …/approvals`）。

        `actions` 原样带上（`(label, choice, style)` → `{label, choice, style}`；基类用
        空串表示「无特殊样式」，服务端只认 default/primary/danger ⇒ 空串归一成 default）。
        成功后把 `approval_id → (session_key, request_id, conversation_id)` 记进
        `_approval_prompts`：控帧只带 approval_id，等待中的那个回合要靠它找回来。
        """
        conversation_id = self._approval_conversation_id(prompt)
        if not conversation_id:
            logger.warning(
                "[flute] 审批卡片未发送：认不出会话（chat_id=%s）⇒ 退回纯文本 /approve 提示",
                prompt.chat_id)
            return SendResult(success=False, error="conversation unknown for approval prompt")
        actions = self._approval_actions(prompt.actions)
        if not actions:
            return SendResult(success=False, error="approval prompt has no usable actions")
        title, body = self._approval_card_text(prompt)
        from urllib.parse import quote
        url = (f"{self.endpoint}/api/v1/conversations/"
               f"{quote(conversation_id, safe='')}/approvals")
        headers = self.identity.auth_headers() if self.identity else {}
        payload = {"title": title, "body": body, "actions": actions}
        try:
            async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=APPROVAL_SEND_TIMEOUT)) as session:
                async with session.post(url, json=payload, headers=headers) as resp:
                    raw = await resp.text()
                    if resp.status != 201:
                        # 拒绝原文进日志（只留状态码等于把排查线索扔掉）
                        logger.warning(
                            "[flute] 审批卡片被拒 HTTP %s（conv=%s actions=%s）｜服务端原文：%s",
                            resp.status, conversation_id,
                            [a["choice"] for a in actions], raw[:300])
                        return SendResult(success=False,
                                          error=f"POST approvals -> HTTP {resp.status}: {raw[:200]}")
                    data = json.loads(raw or "{}")
        except Exception as exc:  # 网络 / 超时 / 坏 JSON：一律判失败 ⇒ 网关走纯文本兜底
            logger.warning("[flute] 审批卡片发送失败（conv=%s）：%s", conversation_id, exc)
            return SendResult(success=False, error=str(exc))

        approval_id = str(data.get("approval_id") or "")
        if not approval_id:
            logger.warning("[flute] 审批卡片响应缺 approval_id（conv=%s）｜%s",
                           conversation_id, raw[:300])
            return SendResult(success=False, error="approval_id missing in response")
        self._remember_approval(approval_id, {
            "session_key": str(getattr(prompt, "session_key", "") or ""),
            "request_id": self._claim_pending_request_id(getattr(prompt, "session_key", "")),
            "conversation_id": conversation_id,
            "expires_at": str(data.get("expires_at") or ""),
        })
        logger.info("[flute] 审批卡片已发出 approval=%s conv=%s actions=%s",
                    approval_id, conversation_id, [a["choice"] for a in actions])
        return SendResult(
            success=True, message_id=approval_id,
            raw_response={"approval_id": approval_id, "conversation_id": conversation_id,
                          "expires_at": str(data.get("expires_at") or ""),
                          "actions": [a["choice"] for a in actions]},
        )

    @staticmethod
    def _approval_card_text(prompt) -> "tuple[str, str]":
        """提示结构 → `(title, body)`，双方都按服务端上限**先裁剪**（超限 = 400）。"""
        title = f"⚠️ {ea_header_text()}"
        if len(title) > APPROVAL_TITLE_MAX:
            title = title[:APPROVAL_TITLE_MAX - 1] + "…"
        body = str(getattr(prompt, "text", "") or "").strip() or str(getattr(prompt, "command", "") or "")
        if len(body) > APPROVAL_BODY_MAX:
            # 保留尾部：最后一行是「超时即不执行」，它比命令第 3000 个字符重要
            body = body[:APPROVAL_BODY_MAX - 200] + "…\n" + body[-199:]
        return title, body

    @staticmethod
    def _approval_actions(actions) -> "List[Dict[str, str]]":
        """`(label, choice, style)` → 服务端认识的 `[{label, choice, style}]`。

        只放行内核的四个决策值（控帧回传的就是这些，多一个值就多一处对不上的可能）；
        文案按 40 字裁剪、样式归一（空串 / 未知 ⇒ default），choice 去重、最多 4 个。
        """
        out: List[Dict[str, str]] = []
        seen = set()
        for row in actions or []:
            try:
                label, choice, style = row
            except (TypeError, ValueError):
                continue
            choice = str(choice or "").strip()
            if choice not in APPROVAL_CHOICES or choice in seen:
                continue
            seen.add(choice)
            style = str(style or "").strip().lower()
            if style not in ("default", "primary", "danger"):
                style = "default"
            out.append({"label": str(label or choice)[:APPROVAL_LABEL_MAX],
                        "choice": choice, "style": style})
        return out[:APPROVAL_ACTIONS_MAX]

    def _approval_conversation_id(self, prompt) -> str:
        """这张卡该发到哪个会话（认不出 ⇒ 空串，调用方不发）。

        顺序：`metadata.conversation_id` / `metadata.thread_id`（v4.7 之后会话的
        thread_id 就是 conversation_id，见 `_conv_from_metadata`）→ 本聊天对端最近一条
        入站带的会话。**不**用「最近一条带会话的入站」兜底（那是进度上报的兜底）：
        并发多会话时它会把卡片投给另一个人。
        """
        conversation_id = self._conv_from_metadata(prompt.metadata)
        if conversation_id:
            return conversation_id
        chat_id = str(getattr(prompt, "chat_id", "") or "")
        sender = self._resolve_target_for_story(chat_id) if chat_id else ""
        if sender:
            known = self._conversation_id_by_sender.get(sender, "")
            if self._looks_like_conversation_id(known):
                return str(known)
        # 私聊的 chat_id 是 `dm:<本端>:<对端>`（v4.7 之前是五段），
        # `_resolve_target_for_story` 认不出三段形状 ⇒ 上一步落空。
        # 入站时这张表按**对端 uid** 记账，所以把 chat_id 里的每一段都试一遍。
        if chat_id.startswith("dm:"):
            for part in chat_id.split(":")[1:]:
                known = self._conversation_id_by_sender.get(part, "")
                if self._looks_like_conversation_id(known):
                    return str(known)
        # 会话键里可能带着 thread 维度（v4.7 §①之后 = conversation_id）。
        for part in str(getattr(prompt, "session_key", "") or "").split(":"):
            if self._looks_like_conversation_id(part):
                return part
        logger.warning(
            "[flute] 审批卡片会话解析失败 chat_id=%s metadata=%s 近端会话表=%s 最近入站=%s",
            chat_id, sorted((getattr(prompt, "metadata", None) or {}).keys()),
            list(self._conversation_id_by_sender.items())[-4:],
            list(self._inbound_ts_by_conv.keys())[-3:])
        return ""

    def _remember_approval(self, approval_id: str, record: Dict[str, str]) -> None:
        """记一条「这张卡在等哪个回合」（有界 LRU）。写入失败不得反噬发送。"""
        try:
            self._approval_prompts[approval_id] = record
            self._approval_prompts.move_to_end(approval_id)
            while len(self._approval_prompts) > APPROVAL_MAP_MAX:
                self._approval_prompts.popitem(last=False)
        except Exception:
            logger.debug("[flute] 审批索引写入失败（已忽略）", exc_info=True)

    def _claim_pending_request_id(self, session_key: str) -> str:
        """这张卡片对应的内核 `request_id`（同会话并发审批时靠它**精确**解铃）。

        取 `list_gateway_approvals(session_key)` 里最后一条**尚未被本适配器认领**的
        request_id：内核在调 notify 之前就已把 entry 入队
        （`tools/approval_gateway_wait._await_gateway_decision`），所以「最新一条未认领」
        就是刚发出去的这张卡。取不到（老内核 / 已被别的面解决）⇒ 空串，入站退回 FIFO。
        """
        session_key = str(session_key or "")
        if not session_key:
            return ""
        try:
            from tools.approval import list_gateway_approvals
            pending = list_gateway_approvals(session_key)
        except Exception:
            return ""
        claimed = {str(rec.get("request_id") or "") for rec in self._approval_prompts.values()}
        for entry in reversed(pending):
            request_id = str(entry.get("request_id") or "")
            if request_id and request_id not in claimed:
                return request_id
        return ""

    def _handle_approval_result(self, frame: dict) -> bool:
        """决策控帧 → `resolve_gateway_approval()`。返回是否真的解铃了一个回合。

        在 WS 读循环里被调用：**任何失败都只记日志**，不抛异常（抛出去断连，
        代价远大于丢一帧）。
        """
        approval_id = str(frame.get("approval_id") or "")
        status = str(frame.get("status") or "").strip().lower()
        record = self._approval_prompts.pop(approval_id, None) if approval_id else None
        if record is None:
            logger.warning(
                "[flute] approval_result 认不出授权（approval_id=%r status=%s）—— "
                "本端无在册（内核重启 / 卡片来自别的进程），丢弃该控帧，连接保持",
                approval_id or "(空)", status or "-")
            return False
        resolved = self._approval_choice(status, str(frame.get("choice") or ""))
        session_key = str(record.get("session_key") or "")
        request_id = str(record.get("request_id") or "")
        if not session_key:
            logger.warning("[flute] approval_result 无会话键（approval=%s）—— 丢弃", approval_id)
            return False
        try:
            from tools.approval import resolve_gateway_approval
            count = (resolve_gateway_approval(session_key, resolved, request_id=request_id)
                     if request_id else 0)
            if not count:
                # 认领错 / 内核已清队 ⇒ 退回 FIFO（同会话最早一条）
                count = resolve_gateway_approval(session_key, resolved)
        except Exception as exc:  # 交回内核失败同样不得断连
            logger.warning("[flute] approval_result 交回内核失败 approval=%s: %s", approval_id, exc)
            return False
        if not count:
            logger.warning(
                "[flute] approval_result 到达时内核已无待决授权（approval=%s choice=%s status=%s）"
                "—— 可能已超时 / 回合已结束，按无操作处理", approval_id, resolved, status or "-")
            return False
        logger.info("[flute] approval_result → 内核 approval=%s choice=%s status=%s",
                    approval_id, resolved, status or "-")
        return True

    @staticmethod
    def _approval_choice(status: str, choice: str) -> str:
        """控帧 → 内核决策值。**fail-closed**：过期 / 认不出 ⇒ deny。"""
        if (status or "").strip().lower() == APPROVAL_STATUS_EXPIRED:
            return APPROVAL_FALLBACK_CHOICE
        value = (choice or "").strip().lower()
        value = APPROVAL_CHOICE_ALIASES.get(value, value)
        return value if value in APPROVAL_CHOICES else APPROVAL_FALLBACK_CHOICE

    def split_target(self, target: str) -> "tuple[str, str]":
        """实例侧入口：带上本实例的订阅频道列表（判据在模块级 `split_target`）。"""
        return split_target(target, self.channels)

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """POST a message to a Flute channel or agent."""
        # ── v4.3 过程叙述 / 工具调用叙述：**跳过**（零副作用，最先判定）────
        # 见文件头 PROCESS_NARRATION_KEY / INTERIM_SEND_KEY 注释。判据：只有「最终的
        # 回复」才是真正的回复消息；内部独白与工具调用叙述不得当智能体消息发出。
        # 双认：本地键（PROCESS_NARRATION_KEY）+ 上游原生 `_interim_send`（新基
        # interim commentary 的实际 metadata），语义同一。
        # 放在最前：跳过必须是**零副作用**的（不解析路由、不继承 story/conversation、
        # 不做类型校验），否则「不发」也可能悄悄改了会话状态。
        if metadata and (
            metadata.get(PROCESS_NARRATION_KEY) or metadata.get(INTERIM_SEND_KEY)
        ):
            self._record_skipped_narration(chat_id, content)
            return SendResult(
                success=True,   # 跳过不是「发送失败」：失败要响，跳过要痕
                message_id=None,
                error=None,
                raw_response={
                    "skipped": PROCESS_NARRATION_SKIP_REASON,
                    "target": chat_id,
                    "chars": len(str(content or "")),
                },
            )
        # ── 1.6.0 目标归一化：**唯一入口**，放在任何会话键 / 台账计算之前 ──────
        # parser（`target_ref.parse_target_ref`）放行的目标可能带显式前缀
        # （`channel:<名字>` / `agent:<id>` / `peer:<id>`）。这里一次性剥成服务端认识的
        # wire id：下游（会话键 / 投递台账 / `_same_peer` / 显示名 / URL）只见 wire id，
        # 前缀不会漏进任何持久化字段。判据与 parser 同源（`target_ref` 里的前缀常量）。
        kind, chat_id = self.split_target(chat_id)
        if kind == "peer":
            # agent_id format (e.g. shepherd:muyangren) → /messages/to
            url = f"{self.endpoint}/api/v1/messages/to"
        else:
            url = f"{self.endpoint}/api/v1/channels/{chat_id}/messages"
        # v4.2: 框架层提示必须**显式**声明（不得继承入站回复类型）—— 见文件头
        # FRAMEWORK_HINT_KEY 注释。busy-ack / 错误提示 / 进度提示走这条。
        framework_hint = bool(metadata and metadata.get(FRAMEWORK_HINT_KEY))
        # ── v4.7 §③ 会话归属（零副作用：只读 metadata，不改任何状态）────────
        # 业务回复才认归属；框架层提示零会话副作用，一律不认（见 FRAMEWORK_HINT 段）。
        # 归属来源顺序见 `_conv_from_metadata`：显式 conversation_id > 会话键带下来的
        # thread_id（v4.7 §① 之后 flute 会话的 thread_id 就是 conversation_id）。
        conv_hint = "" if framework_hint else self._conv_from_metadata(metadata)
        resolved_target = self._resolve_target_for_story(chat_id)
        conv_key = self._conv_key(resolved_target, conv_hint)
        # v1.5 §L2: 出站对端组键（与 conversation_id 无关）—— 供抑制闸判「本体是否已接管」。
        peer_key = self._peer_key_for_outbound(resolved_target)
        # ── v4.6 投递归属 · ② 收尾**只来自声明**：框架在回合边界写出一次 ─────────
        # 位置：**在任何类型推断之前**（推断是旧路径，本卡对它零新增条件）。
        # 判据：本条出站**没有**显式声明的类型 ⇒ 它就是框架的「回合末投递」那条腿；
        #   本回合对该会话**声明过**收尾 ⇒ 用**声明的类型与正文**写出这一条
        #   （进投递台账：先记欠账 → 发 → 结算 → 失败可重投）；
        #   **没声明过** ⇒ 不写（下方回投闸按既有理由拦下，会话留在未闭合可见面）。
        # 人类角度（`origin = feishu:*`）**不取声明**：那里回合末文本就是回答（逐字不变）。
        declared: Optional[Dict[str, Any]] = None
        if not framework_hint and not (
            metadata and (metadata.get("flute_type") or metadata.get("msg_type"))
        ):
            origin_now = self._inbound_origin_for(conv_key, peer_key)
            if not origin_now.startswith(HUMAN_ORIGIN_PREFIX):
                declared = self._find_declaration(conv_hint, resolved_target)
            if declared is not None:
                content = declared.get("content") or content
                conv_hint = str(declared.get("conversation_id") or conv_hint)
                conv_key = self._conv_key(resolved_target, conv_hint) or conv_key
                metadata = dict(metadata or {})
                metadata["flute_type"] = str(declared.get("msg_type") or "")
                # 来源标记：这一条是**框架代写的声明**（不是模型直发的收尾）——
                # 因此下面「query ⇒ answer」这类**推断改写**对它不适用（声明为准）。
                metadata[CLOSURE_DECLARATION_KEY] = True
                if declared.get("story_id"):
                    metadata.setdefault("story_id", declared["story_id"])
                logger.info(
                    "[flute] 回合边界写收尾（来自声明）：to=%s conversation=%s msg_type=%s "
                    "chars=%d —— 声明者 platform=%s session=%s（v4.16：谁声明的可查）",
                    resolved_target, conv_hint or "(未知)", declared.get("msg_type"),
                    len(str(content or "")),
                    str((declared.get("declared_by") or {}).get("platform") or "-"),
                    str((declared.get("declared_by") or {}).get("session_id") or "-"),
                )
        # v4.1: Default reply type based on last inbound type（**契约主名**）
        # query → answer (one-shot), deliver/done（终态）→ chat (no reply),
        # task → deliver, feedback → reply, reply → deliver
        # v1.4: 先归一化再比较 —— 契约把 `done` 改名 `deliver` 时这里自动跟随。
        # v4.7 §②: 归属已知时**只认本会话的入站类型** —— 同对端另一个会话的入站
        # 不得决定本条出站的类型（旧的全局 `_last_inbound_type` 会被最后一次入站覆盖）。
        last = self._last_inbound_type_for(conv_key)
        if framework_hint:
            msg_type = FRAMEWORK_HINT_TYPE
        elif last == "query":
            msg_type = "answer"
        elif last == "deliver":
            msg_type = "chat"
        elif last == "task":
            msg_type = "deliver"
        elif last == "feedback":
            msg_type = "reply"
        elif last == "reply":
            msg_type = "deliver"
        else:
            msg_type = "chat"
        # LLM can override, but v4.1 query→answer is enforced
        # v1.2: 指定了类型而类型**不在服务端声明的集合内** → 拒绝发送（fail loudly），
        # 不再静默继承 _last_inbound_type。本次线上故障就是这里回落到 chat 造成的。
        # v4.2: 框架层提示**不参与**「继承/强制」逻辑 —— 它是 FYI，不是业务回复。
        # v1.7: `declared_type` = 调用方**显式声明**的归一化类型（无声明 ⇒ 空串）。
        # 它只服务一件事：回执里如实回显「声明了什么 / 实际落库是什么」——工具面
        # 不得再拿**请求值**冒充落库值（见回执 `effective_type` 与 tools 侧使用点）。
        declared_type = ""
        if metadata:
            requested = metadata.get("flute_type", metadata.get("msg_type", ""))
            if framework_hint:
                if requested and _normalize_type(str(requested)) != FRAMEWORK_HINT_TYPE:
                    logger.warning(
                        "[flute] 框架层提示指定类型 %s → 强制 %s（框架提示不参与状态机；"
                        "依据见 send() 内框架提示段的注释）",
                        requested, FRAMEWORK_HINT_TYPE,
                    )
            elif requested:
                t = requested
                declared_type = _normalize_type(str(t))
                gate_error = self._check_outbound_contract(t)
                if gate_error:
                    self._alert_outbound_refused(t, gate_error)
                    return SendResult(success=False, error=gate_error)
                if t not in _FLUTE_TYPES:
                    # ⑤ L1 降级续跑：服务端声明了、适配器本地不认识 → 走兜底通道（CLI）
                    fallback = await self._send_via_fallback_cli(chat_id, content, t, metadata)
                    if fallback.success:
                        return fallback
                    self._alert_outbound_refused(t, fallback.error or "")
                    return SendResult(
                        success=False,
                        error=self._mismatch_error(
                            t, detail=f"兜底通道也失败：{fallback.error or '未知原因'}"
                        ),
                    )
                if metadata.get(CLOSURE_DECLARATION_KEY) and is_closing_type(t):
                    # v4.6 投递归属：**声明为准** —— 这条收尾的类型只来自声明，
                    # 因此下面两条「按入站类型改写」的推断对它一律不适用
                    # （「不得从入站类型 / 最近类型推断收尾类型」是硬约束）。
                    # 合法性仍归**契约状态机**裁决（会话已知 ⇒ 下方 `_check_conv_type`
                    # 教学式拒绝；未知 ⇒ 按声明发出，服务端是最终裁判）。
                    msg_type = t
                elif last == "query" and t != "answer":
                    # v4.1 契约规则：`query` 的回复必须是 `answer`（一次性咨询）——
                    # 这条**改写保留**，但从 v1.7 起**不再静默**：显式声明与落库类型
                    # 不一致必须有痕（回执如实回显 + 这行 WARNING），否则工具面又会
                    # 「回请求值、落库是另一个值」，调用方与排查者两边都被误导。
                    logger.warning(
                        "[flute] 显式声明类型被契约规则改写：%s → answer（上一轮入站 "
                        "query ⇒ 一次性咨询强制 answer）to=%s conversation=%s —— "
                        "回执按**落库类型**如实回显",
                        t, chat_id, conv_hint or "-",
                    )
                elif last == "deliver" and t != "chat" and not self._is_opening_type(t):
                    # v1.7: 显式声明的**回复型**同样按声明发出 —— v1.6 只把开轮类型从
                    # 这条压降分支里摘出来，回复型（feedback / reply / deliver…）仍被
                    # 静默压成 chat。后果与 4507 同一形态（工具回 success、落库却是
                    # chat，双方都不报错），且多走一步：**提问原语**按「我发的是
                    # feedback」挂起等 reply，而对端收到的是 chat（FYI，不欠回复）⇒
                    # 空挂满预算的「幻影 ask」（2026-10-07 线上 4557 实证）。
                    # 判据与 v1.6 同源：显式声明不受「入站默认类型」改写；合法性仍归
                    # 契约状态机（会话已知 ⇒ 教学式拒绝；未知 ⇒ 按声明发出，服务端是
                    # 最终裁判 —— 「拒绝/落库都要响，绝不静默降级」）。
                    logger.info(
                        "[flute] 终态入站（最后一轮入站=%s）上收到显式声明 %s ⇒ "
                        "按声明发出（不得静默压成 chat）：to=%s conversation=%s",
                        last, t, chat_id, conv_hint or "-",
                    )
                    msg_type = t
                else:
                    msg_type = t
        # ── v4.15 创建权闸：分身不得开新会话（判据 = 会话来源平台，**不是** origin）────
        # 位置与 flow `_authority_refusal` 对齐（「归一化之后、生成 conv id 之前」＝
        # **拒绝时一行状态都不改**）：本插入点在**类型定稿之后、任何本地状态写入与 HTTP
        # 出口之前** —— 下面的 story / conversation 继承、body 组装、POST 一律不发生。
        # 不拦这三种（它们的早退都在本插入点之上）：`framework_hint`（框架提示，强制 chat）、
        # 显式声明（`CLOSURE_DECLARATION_KEY`，收尾型）、入站继承并闭合的自动回投。
        # 判据只有一个：`may_open_conversation()`（**与工具层预检同源** —— 同文件里两套
        # 识别正是 flow 侧 F3 的教训）。
        if is_opening_type(msg_type):
            creation = may_open_conversation(msg_type)
            decision = (
                DECISION_UNKNOWN if creation.actor == ACTOR_UNKNOWN
                else (DECISION_ALLOWED if creation.allowed else DECISION_REFUSED)
            )
            self._record_creation_decision(
                decision=decision,
                actor=creation.actor,
                reason_code=creation.reason_code,
                reason_detail=creation.reason_detail,
                chat_id=chat_id,
                conv_id=conv_hint or (conv_key[1] if conv_key else ""),
                msg_type=msg_type,
                content=content,
            )
            if not creation.allowed:
                error = creation_refusal_error(msg_type)
                self._alert_creation_refused(msg_type, creation.reason_detail)
                logger.info(
                    "[flute] 本地拒绝分身开新会话（零出口、零会话状态改动）："
                    "type=%s to=%s actor=%s —— 已把正确姿势回给调用方",
                    msg_type, resolved_target, creation.actor,
                )
                return SendResult(success=False, error=error)
            if creation.actor == ACTOR_UNKNOWN:
                # 升级条件（不可静默）：unknown **且**开新会话类 ⇒ 除留痕外必须一次性告警
                # —— 一个 flute 发送里出现无法归因的开新会话，最大嫌疑是寄存器漏绑。
                self._alert_creation_refused(msg_type, creation.reason_detail)
        # ── v4.7 §③ 自动回投校验归属：只发「本会话欠对端的那一条」────────────
        # 放在类型定稿之后、任何继承之前：跳过必须**零会话副作用**（同过程叙述那条路），
        # 否则「不发」也可能悄悄改了会话状态。
        skip_reason = self._auto_return_skip_reason(
            metadata=metadata, framework_hint=framework_hint,
            msg_type=msg_type, conv_key=conv_key, peer_key=peer_key,
        )
        if skip_reason:
            if skip_reason == OWNER_TAKEOVER_SKIP_REASON:
                # v1.5: 「已交本体」后的自动回投 —— 走 v1.5 专属留痕队列。
                self._record_skipped_owner_takeover(
                    chat_id, conv_hint or (conv_key[1] if conv_key else ""),
                    msg_type, content, skip_reason,
                )
            else:
                self._record_skipped_auto_return(chat_id, conv_hint, msg_type, content, skip_reason)
            return SendResult(
                success=True,   # 跳过不是「发送失败」：失败要响，跳过要痕
                message_id=None,
                error=None,
                raw_response={
                    "skipped": skip_reason,
                    "target": chat_id,
                    "conversation_id": conv_hint,
                    "msg_type": msg_type,
                    "chars": len(str(content or "")),
                },
            )
        # v4.2: 框架层提示零会话副作用 —— story_id / conversation_id 一律不继承、
        # 不挂载（不得把自己写进业务会话；服务端对 chat 直接绕过状态机）。
        # ── story_id：**只做不透明回显**（v4.8 跨体系契约）────────────────────
        # 对端在本会话给过 story_id ⇒ 原样带回（体系内链路的上下文连续性）；
        # 对端没给过 ⇒ **不携带该字段**。不创建、不解释、不校验。
        # 只认**对端显式给过**的值：入站自动生成的追踪用 id（`flute-<ts>-<hash>`）
        # 不进下面两张映射（注册发生在生成之前，见 _dispatch_ws_message 顺序），
        # 因此绝不会被回显出去。
        # v4.7 §②: 归属已知时**只认本会话**的 story —— 同对端另一个会话的 story
        # 不得被继承（旧映射只作会话未知时的兜底）。
        if (
            not framework_hint
            and not (metadata and metadata.get("story_id"))
            and _normalize_type(msg_type) in _canonical_group(_STORY_BOUND_TYPES)
        ):
            # Resolve target to find if we have a tracked story_id for this conversation
            # v4.8 §③（对端给了原样带回、不给就不带）：归属**已知** ⇒ 只认本会话的
            # story（v4.7 注释即此意，实现过去漏了这层门）—— 同对端另一个会话的
            # story 不得串进本会话，否则等于把对端在别处给的 story 回显到本会话，
            # 即本端替对端建 Story。旧 `sender → 值` 映射只作**会话未知**时的兜底。
            if conv_key:
                inherited = self._story_id_by_conv.get(conv_key, "")
            else:
                inherited = self._story_id_by_sender.get(resolved_target, "")
            if inherited:
                if metadata is None:
                    metadata = {}
                metadata["story_id"] = inherited
                logger.info("[flute] Auto-injected story_id=%s for reply to %s", inherited, resolved_target)

        # v4.1: Auto-inherit conversation_id from inbound context
        # Only reply types (feedback/reply/done/answer) inherit — task/query are
        # initiators and let the server generate a fresh conversation_id.
        # v4.7 §②: 归属已知时优先用它（会话键带下来的 thread_id / 显式 conversation_id），
        # 再退到旧的 sender 兜底 —— 回复落在**本会话**，不再被同对端另一个会话顶掉。
        has_conv = bool(not framework_hint and metadata and metadata.get("conversation_id"))
        if not has_conv and _normalize_type(msg_type) in _canonical_group(_CONV_INHERIT_TYPES):
            inherited_conv = conv_hint or self._conversation_id_by_sender.get(resolved_target, "")
            if inherited_conv:
                if metadata is None:
                    metadata = {}
                metadata["conversation_id"] = inherited_conv
                logger.info("[flute] Auto-injected conversation_id=%s for reply to %s", inherited_conv, resolved_target)

        # ── v4.8: **类型不受 story 有无影响**（跨体系契约）─────────────────────
        # 旧行为（v3.2）：无 story_id ⇒ task/feedback/reply/deliver 一律**降级成
        # chat**。后果链（2026-10-02 线上实证）：Story 只在 Shepherd 体系内产生
        # ⇒ Hermes 对**任何**对端都发不出真正的 deliver / feedback / reply，只能发
        # chat；而 chat **绕过状态机** ⇒ 对话既不答复也不闭合，对端把这条当
        # **新需求**再唤醒一次（同一条 request 唤醒两次的另一半原因）。
        # 现行为：类型照实发出；缺 story 就**不携带 story_id 字段**。
        # ⚠️ 防回声的**本意保留** —— 改由 `framework_hint`（框架自造过程提示）承担：
        # 它在类型定性处就已强制 chat 且零会话副作用（见上文 FRAMEWORK_HINT_* 全段，
        # 挂 conversation_id / story_id 处也各自带 `not framework_hint` 守卫），
        # 子 agent 的回声照旧出不去，与 story 有无无关。
        #
        # 若真的没 story 就不该发，那是**契约层**的事（服务端 4xx 会原文回给模型），
        # 不在客户端偷偷改写类型 —— 静默改道正是本次故障的根因。

        # v4.1: Filter system messages (gateway shutdown, restart, etc.)
        if FluteAdapter._is_system_message(content):
            return SendResult(success=False, error="此消息为系统通知，不应通过牧笛发送。Flute 仅用于 A2A Agent 通信。")

        # ── v4.8: 状态机校验改挂**会话**（跨体系唯一锚点）─────────────────────
        # 旧行为（v4.0）：`if story_id and msg_type != "chat"` ⇒ **无 story 时完全
        # 不校验**（既发不对，也不校验）。
        # 现行为：会话在 ⇒ 按**会话**校验（`_conv_state`，与 Story 腿同源规则）；
        # 会话未知但有 story ⇒ 退回 Story 腿（体系内老链路一字不改）；都没有 ⇒
        # 无锚点可判，不做本地裁决（服务端仍是最终裁判）。
        story_id = metadata.get("story_id", "") if (metadata and not framework_hint) else ""
        conv_id = "" if framework_hint else self._conv_from_metadata(metadata)
        if msg_type != "chat":
            err = (
                self._check_conv_type(conv_id, msg_type) if conv_id
                else FluteAdapter._check_type(story_id, msg_type) if story_id
                else None
            )
            if err:
                return SendResult(success=False, error=err)

        # conversation_id: let server handle it. Only pass if explicitly provided.
        body = {
            "sender": self.agent_id,
            "content": content,
            "msg_type": msg_type,
        }
        # /messages/to requires "to" field for display_name resolution
        if url.endswith("/to"):
            body["to"] = chat_id
            body["from"] = self.agent_id
        # v4.2: 框架层提示不挂 conversation_id / story_id（零会话副作用）
        if metadata and metadata.get("conversation_id") and not framework_hint:
            body["conversation_id"] = metadata["conversation_id"]

        if metadata and metadata.get("story_id") and not framework_hint:
            body["story_id"] = metadata["story_id"]

        # ── v4.6 投递归属 · ④ 幂等键：每条出站带稳定 `msg_id` ────────────────
        # 服务端按 `(sender, msg_id)` 去重（真源 `delivery_ownership.idempotency_key`）⇒
        # 重投**永远安全**；键由「会话 ＋ 类型 ＋ 内容摘要」派生 ⇒ 跨重试、跨进程稳定
        # （收尾失败重投那几次拿到的是**同一个键**，对端只会收到一条）。
        body[MSG_ID_FIELD] = self._outbound_msg_id(
            str(body.get("conversation_id") or conv_hint or resolved_target or ""),
            msg_type,
            content,
        )

        # v2.1: Auto-transmit origin (return-to-origin closed loop).
        # Priority: inbound-recorded origin (透传) → self-initiated flute.
        # v4.7 §②: 归属已知时只认本会话的 origin（同对端另一个会话的 origin 不得串）。
        origin = self._origin_by_conv.get(conv_key, "") if conv_key else ""
        if not origin:
            origin = self._origin_by_sender.get(resolved_target, "")
        if not origin:
            origin = f"flute:{self.agent_id}"
        body["origin"] = origin

        # Use asyncio.wait_for() instead of aiohttp ClientTimeout to avoid
        # "Timeout context manager should be used inside a task" errors when
        # invoked via asyncio.run_coroutine_threadsafe() from cron jobs.
        # Always create a fresh ClientSession to avoid cross-loop Future errors.
        async def _do() -> SendResult:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=body) as resp:
                    if resp.status not in (200, 201):
                        err_text = await resp.text()
                        # 拒绝原文进日志 —— 只留状态码等于把「给发送方模型看的一句话」
                        # 扔掉（见 _summarize_rejection 上方注释）。
                        logger.warning(
                            "[flute] 出站被拒 HTTP %s %s（msg_type=%s to=%s story=%s）"
                            "｜服务端原文：%s",
                            resp.status, getattr(resp, "reason", "") or "",
                            msg_type, chat_id, body.get("story_id") or "-",
                            _summarize_rejection(err_text),
                        )
                        # v1.4: 拒绝原文**结构化回给模型**（不只写日志）——
                        # 模型在同一轮里就能按 allowed_types 自我纠正。
                        error = FluteAdapter._server_rejection_error(resp.status, err_text)
                        self._alert_outbound_refused(msg_type, _summarize_rejection(error))
                        # ── v4.13 B-2: 拒绝正文里的会话事实 ⇒ 覆盖本地缓存 ──
                        # 服务端已经明说了（`conversation` 回执 / `allowed_types` /
                        # `code`）⇒ 本地照做，别拿旧状态重发同一条。
                        self._apply_refusal_facts(
                            FluteAdapter._parse_json_dict(err_text),
                            conv_id=str(body.get("conversation_id") or conv_id or ""),
                        )
                        return SendResult(
                            success=False,
                            error=error,
                            raw_response={
                                "contract": get_contract().source,
                                "fingerprint": get_contract().fingerprint,
                                "http_status": resp.status,
                                "server_body": err_text,
                            },
                        )
                    result = await resp.json()
                    # v4.9 D1: 经本适配器**成功发送** → 台账记一行（走的哪条腿 = http）。
                    # fail-silent：台账失败不得反噬发送（_record_send_ledger 内部已吞）。
                    self._record_send_ledger(
                        message_id=result.get("id", ""),
                        target=chat_id,
                        msg_type=msg_type,
                        leg=SEND_LEG_HTTP,
                        conversation_id=str(body.get("conversation_id") or ""),
                    )
                    # v4.0: Update state after successful send
                    if story_id:
                        FluteAdapter._update_state(story_id, msg_type)
                    # ── v4.13 B-1: 出站 2xx 的服务端**会话回执** ⇒ 照它覆盖 ────
                    # A: 本地会话状态只是缓存，真源在服务端 —— 回执在手就照它覆盖
                    # （含 `closed=true` ⇒ 本会话立刻是「已闭合 / 不欠」）。
                    # 回执缺失（`FLUTE_TERMINAL_GATE=off` / 老服务端）⇒ 退回本地兜底，
                    # 保住既有的会话状态机推进（客户端必须能在无回执时照常收发）。
                    receipt_conv = self._apply_conv_receipt(
                        result.get("conversation"),
                        conv_id=str(body.get("conversation_id") or conv_id or ""),
                        source="send_2xx",
                    )
                    if not receipt_conv and conv_id:
                        self._update_conv_state(conv_id, msg_type)
                    # ── v4.13 C: **本地清账** —— 闭合型答复落地即「已闭合」──────
                    # 同回合即时生效：回执可能要等，而回合末回投 8 秒级后就到。
                    # 会话号取「有效归谁」：回执给的 > 本地继承/显式给的那个。
                    if not framework_hint and _normalize_type(msg_type) in _canonical_group(_CONV_CLOSING_TYPES):
                        receipt = result.get("conversation")
                        conv_from_receipt = (
                            str(receipt.get("conversation_id") or "")
                            if isinstance(receipt, dict) else ""
                        )
                        self._mark_conv_closed(
                            conv_from_receipt or conv_id or str(body.get("conversation_id") or ""),
                            msg_type,
                            via="send_2xx",
                        )
                        self._close_open_conversation(
                            resolved_target, str(body.get("conversation_id") or "")
                        )
                    # v3.1 → v2.0: Bridge outbound to own Feishu with structured message support
                    target_name = self._resolve_target_name(chat_id, self.agent_id)
                    self._bridge_to_feishu_v2(body, target_name, msg_type, direction="outbound")
                    # v4.6: 收尾**成功写出** ⇒ 声明销账（失败**不销** ⇒ 重投仍拿得到同一份
                    # 声明、同一个 `msg_id` —— 服务端去重保证对端只收到一条）。
                    if declared is not None:
                        self._consume_declaration(declared)
                    return SendResult(
                        success=True,
                        message_id=str(result.get("id", "")),
                        raw_response={
                            MSG_ID_FIELD: str(body.get(MSG_ID_FIELD) or ""),
                            "msg_type": msg_type,
                            # v1.7: 「如实回显」的两个加法字段 —— 工具面据此把**落库
                            # 类型**（而不是请求值）回给调用方：`declared_type` 是调用方
                            # 声明的归一化类型，`effective_type` 是真正写进请求体、落进
                            # `flute_messages.msg_type` 的那一个（二者不等 ⇒ 调用方与
                            # 排查者都能看见改写发生过）。老调用方读不到也不受影响。
                            "declared_type": declared_type,
                            "effective_type": _normalize_type(msg_type),
                            # v4.14: 会话号进回执 —— 提问原语拿它回填待答登记（权威值，
                            # 由服务端给；本端不猜）。加法字段：老调用方读不到也不受影响。
                            "conversation_id": str(body.get("conversation_id") or ""),
                            "closure_declaration": declared is not None,
                        },
                    )

        try:
            return await asyncio.wait_for(_do(), timeout=HTTP_TIMEOUT)
        except asyncio.TimeoutError:
            return SendResult(success=False, error="Flute send timed out")
        except Exception as e:
            return SendResult(success=False, error=str(e))

    # ── Utility ────────────────────────────────

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """Return channel metadata."""
        return {"name": f"#{chat_id}", "type": "flute_channel"}

    @staticmethod
    def _lookup_story_title(story_id: str) -> str:
        """Query Shepherd flow.db to get story title for Agent context injection."""
        try:
            import sqlite3
            db_path = os.path.expanduser("~/.shepherd/data/flow.db")
            db = sqlite3.connect(db_path)
            row = db.execute(
                "SELECT title FROM flow_stories WHERE id = ?", (story_id,)
            ).fetchone()
            db.close()
            if row and row[0]:
                return row[0]
        except Exception:
            pass
        return ""


# ── Out-of-process 发送：`_send_via_adapter` 的第 ② 条腿 ────────────────
#
# `tools/send_message_tool._send_via_adapter` 是三级降级：
#   ① 进程内 gateway runner 的活适配器（`_gateway_runner_ref()`）
#   ② 平台注册表上该平台的 `standalone_sender_fn`（网关不在本进程时用）
#   ③ 报错 "No live adapter ..."
#
# 插件注册的平台随注册就进平台注册表（`PluginContext.register_platform`），② 因此天然
# 可用 —— 「网关之外的进程」（cron、kanban worker 本来就跑在独立进程里）也能发牧笛消息。
#
# 等价性纪律：注册表一旦命中就**不再**走别处的分支，所以登记项必须与进程内路径等价
# （工厂 / 依赖检查 / 配置检查三者对齐）—— 「在降级路径上抄一份」正是过去一次故障的
# 成因，这一节不重复那个错误：`standalone_send` 直接构造本文件的适配器并调它的 `send()`。


async def standalone_send(
    pconfig: PlatformConfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[List[str]] = None,
    force_document: bool = False,
    flute_type: Optional[str] = None,
) -> Dict[str, Any]:
    """网关外进程（cron / kanban worker）发一条牧笛消息 —— 第 ② 条腿。

    与进程内 `FluteAdapter.send()` **同源**：直接构造适配器并调它的 `send()`。
    因此

      * 类型契约只有一份（`_FLUTE_TYPES`）—— 这里不重写、
        不筛选、不补白名单，杜绝「同一份清单散在两处、一处升级漏改」；
      * 目标路由（`dm:` / 频道 / `agent_id`）、story/conversation 继承规则、
        状态机校验与错误文案，和进程内路径是**同一段代码**；
      * 返回契约对齐 `_send_via_adapter` 的期望：成功
        `{"success": True, "message_id": ...}`，失败 `{"error": ...}`。

    与进程内路径的唯一差别是**没有 WS 连接**：`_server_declared_types` 为空 ⇒
    出站允许集退回本地契约 `_FLUTE_TYPES`（v1.2：未握手不得因缺协商拒发）。
    """
    if media_files:
        # 牧笛没有媒体通道；进程内 `_send_via_adapter` 对 flute 同样只发文本。
        # 记一行日志而不是静默丢弃 —— 独立进程里没人替你看见这件事。
        logger.warning(
            "[flute] standalone send 不支持媒体附件，已忽略 %d 个（chat_id=%s）",
            len(media_files), chat_id,
        )
    adapter = FluteAdapter(pconfig)
    metadata: Dict[str, Any] = {}
    if thread_id:
        metadata["thread_id"] = thread_id
    if flute_type:
        # 与进程内 `_send_via_adapter` 逐字同义：类型由调用方显式声明，
        # 适配器不做「按入站类型猜」的降级（v1.2 出站类型不得静默降级）。
        metadata["flute_type"] = flute_type
    result = await adapter.send(
        chat_id=chat_id, content=message, metadata=metadata or None
    )
    if result.success:
        # v1.7: 与进程内路径**同一形状**的工具面 payload（如实回显落库类型 / 跳过 / 会话号）
        try:
            from .tools import send_receipt_payload

            return send_receipt_payload(result)
        except Exception:  # pragma: no cover - 最小化环境（工具面不可导入）⇒ 最小回执
            logger.debug("[flute] 回执工具面不可用，退回最小形状", exc_info=True)
            return {"success": True, "message_id": result.message_id}
    return {"error": result.error or "Flute standalone send failed"}


