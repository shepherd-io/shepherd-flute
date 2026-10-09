#!/usr/bin/env python3
"""牧笛协议真源加载器 · Flute protocol spec loader
================================================================

`spec/protocol.yaml` 是牧笛对接协议的**唯一真源**（消息类型集 / 字段与必填 /
状态机转移 / 端点与传输）。本模块把它读进来，并派生出四处消费面：

  ① 服务端校验           `validate_transition()` / `rejection_for()` / `is_strict()`
  ② CLI choices 与 help  `cli_choices()`
  ③ MCP 工具 schema      `mcp_tool_schema()`（同时落盘 spec/derived/）
  ④ conformance 用例      `conformance_cases()`（同时落盘 spec/derived/）

**协议版本**（跨仓唯一字段）：`spec/protocol.yaml` → `protocol.version`。本模块**只读、不复制**
—— `get_spec().version` / `protocol_version()`；命令行取法 `python3 protocol_spec.py --version`。
它与两仓各自的产品版本号相互独立、不要求同号（见真源里「协议版本 · 唯一字段」注释）。

以及三件「协议协商」用的事：

  * `fingerprint` —— 对接契约指纹（对影响下游的部分做规范化哈希）
  * `evaluate_client()` —— 差集回算 + 变更分级（L0/L1/L2/L3）
  * `diagnose()` —— 按适配器名与版本给出缺失类型 / conformance 用例 / 修复项

协商模型与分级判定的完整说明见 `docs/protocol-negotiation.md`。
适配器的「类型白名单」位置由本机环境变量定位（`search_roots` 支持 ${VAR}），
公开真源里不写死任何本机绝对路径。

零硬依赖：优先用 PyYAML；不可用时回落到内置 mini 解析器（只支持本真源
使用的简单 YAML 子集）。两条路径的等价性由 tests/test_protocol_spec.py 保证。
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
import re
import sys

SPEC_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spec", "protocol.yaml")
DERIVED_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spec", "derived")


def expand_root(root: str) -> str:
    """展开 ``search_roots`` 里的 ``${VAR}`` / ``~``；未解析到的变量返回 ""（跳过）。

    为什么用环境变量：本机部署路径不该写进公开的协议真源（spec/protocol.yaml）。
    没配置该变量的机器上，「手工修改点」不猜路径 —— 只少一条建议，不算错。
    """
    expanded = os.path.expandvars(os.path.expanduser(str(root or "")))
    return "" if "$" in expanded else expanded


# ════════════════════════════════════════════════════════════════
#  1. 加载：PyYAML 优先，mini 解析器兜底
# ════════════════════════════════════════════════════════════════

def _strip_comment(line: str) -> str:
    """去掉行尾注释（引号内的 # 不算注释）。"""
    out = []
    quote = None
    for i, ch in enumerate(line):
        if quote:
            out.append(ch)
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
            out.append(ch)
        elif ch == "#" and (i == 0 or line[i - 1] in " \t"):
            break
        else:
            out.append(ch)
    return "".join(out).rstrip()


def _split_kv(text: str):
    """按「冒号 + 空格（或行尾冒号）」切出 key / value。"""
    quote = None
    for i, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
        elif ch == ":":
            if i + 1 >= len(text) or text[i + 1] in " \t":
                return text[:i].strip(), text[i + 1:].strip()
    raise ValueError(f"not a key/value pair: {text!r}")


def _is_kv(text: str) -> bool:
    try:
        _split_kv(text)
        return True
    except ValueError:
        return False


def _split_flow(text: str):
    """切分流式列表/映射内的元素（尊重引号与嵌套括号）。"""
    items, buf, quote, depth = [], [], None, 0
    for ch in text:
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
            buf.append(ch)
        elif ch in "[{":
            depth += 1
            buf.append(ch)
        elif ch in "]}":
            depth -= 1
            buf.append(ch)
        elif ch == "," and depth == 0:
            items.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    if "".join(buf).strip():
        items.append("".join(buf).strip())
    return items


def _unquote(body: str, quote: str) -> str:
    """按 YAML 语义还原引号串内容（双引号处理反斜杠转义，单引号处理 '' ）。"""
    if quote == "'":
        return body.replace("''", "'")
    escapes = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "\\": "\\", "/": "/"}
    return re.sub(r"\\(.)", lambda m: escapes.get(m.group(1), m.group(1)), body)


def _scalar(text: str):
    """标量解析：引号串 / 布尔 / 空值 / 数字 / 流式列表 / 流式映射 / 裸串。"""
    t = text.strip()
    if len(t) >= 2 and t[0] == t[-1] and t[0] in "\"'":
        return _unquote(t[1:-1], t[0])
    if t.startswith("[") and t.endswith("]"):
        inner = t[1:-1].strip()
        return [_scalar(x) for x in _split_flow(inner)] if inner else []
    if t.startswith("{") and t.endswith("}"):
        inner = t[1:-1].strip()
        out = {}
        for chunk in _split_flow(inner) if inner else []:
            k, v = _split_kv(chunk)
            out[k] = _scalar(v)
        return out
    if t in ("true", "True", "yes", "on"):
        return True
    if t in ("false", "False", "no", "off"):
        return False
    if t in ("null", "None", "~", ""):
        return None
    if re.fullmatch(r"-?\d+", t):
        return int(t)
    if re.fullmatch(r"-?\d+\.\d+", t):
        return float(t)
    return t


def _parse_map(lines, idx: int, indent: int):
    result = {}
    while idx < len(lines) and lines[idx][0] == indent and not lines[idx][1].startswith("-"):
        key, val = _split_kv(lines[idx][1])
        idx += 1
        if val == "":
            if idx < len(lines) and lines[idx][0] > indent:
                result[key], idx = _parse_any(lines, idx, lines[idx][0])
            else:
                result[key] = None
        else:
            result[key] = _scalar(val)
    return result, idx


def _parse_list(lines, idx: int, indent: int):
    items = []
    while idx < len(lines) and lines[idx][0] == indent and lines[idx][1].startswith("-"):
        rest = lines[idx][1][1:].strip()
        idx += 1
        if rest == "":
            if idx < len(lines) and lines[idx][0] > indent:
                val, idx = _parse_any(lines, idx, lines[idx][0])
            else:
                val = None
            items.append(val)
            continue
        if not _is_kv(rest):
            items.append(_scalar(rest))
            continue
        entry = {}
        key, val = _split_kv(rest)
        if val == "":
            if idx < len(lines) and lines[idx][0] > indent and not lines[idx][1].startswith("-"):
                entry[key], idx = _parse_any(lines, idx, lines[idx][0])
            else:
                entry[key] = None
        else:
            entry[key] = _scalar(val)
        # 续行：比列表缩进更深的 key（通常是 indent + 2）
        while idx < len(lines) and lines[idx][0] > indent and not lines[idx][1].startswith("-"):
            k, v = _split_kv(lines[idx][1])
            key_indent = lines[idx][0]
            idx += 1
            if v == "":
                if idx < len(lines) and lines[idx][0] > key_indent:
                    entry[k], idx = _parse_any(lines, idx, lines[idx][0])
                else:
                    entry[k] = None
            else:
                entry[k] = _scalar(v)
        items.append(entry)
    return items, idx


def _parse_any(lines, idx: int, indent: int):
    if lines[idx][1].startswith("-"):
        return _parse_list(lines, idx, indent)
    return _parse_map(lines, idx, indent)


def mini_yaml_load(text: str) -> dict:
    """只支持本真源使用的简单 YAML 子集（块式映射/列表 + 流式列表 + 引号串）。"""
    lines = []
    for raw in text.splitlines():
        line = _strip_comment(raw)
        if not line.strip():
            continue
        lines.append((len(line) - len(line.lstrip(" ")), line.strip()))
    if not lines:
        return {}
    value, _ = _parse_any(lines, 0, lines[0][0])
    return value


def load_raw_spec(path: str = SPEC_PATH) -> dict:
    """读取真源 YAML（PyYAML 优先，mini 兜底）。"""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        import yaml  # type: ignore
        return yaml.safe_load(text)
    except ImportError:
        return mini_yaml_load(text)


# ════════════════════════════════════════════════════════════════
#  2. 指纹
# ════════════════════════════════════════════════════════════════

def _semver_key(version: str) -> tuple:
    parts = re.findall(r"\d+", version or "")
    return tuple(int(p) for p in parts) if parts else (0,)


def version_key(version: str) -> tuple:
    """公开的 semver 比较键（server 侧版本校验用）。"""
    return _semver_key(version)


def compute_fingerprint(raw: dict) -> str:
    """对接契约指纹 —— 对「影响下游的部分」做规范化哈希。

    只包含五类结构性契约：类型集 / 字段与必填 / 状态机转移 / 端点与传输 /
    投递归属（v4.6 接入方义务）。**不包含**：版本号、摘要文案、tolerance /
    breaking 这类本地策略 —— 纯文档或策略改动不应造成指纹漂移（L0）。
    """
    ownership = raw.get("delivery_ownership") or {}
    payload = {
        "message_types": sorted(t["name"] for t in raw["message_types"]),
        "deprecated_aliases": sorted(
            ({"alias": a["alias"], "canonical": a["canonical"]}
             for a in (raw.get("deprecated_aliases") or [])),
            key=lambda d: d["alias"],
        ),
        "fields": sorted([
            {
                "name": f["name"],
                "body_key": f.get("body_key", f["name"]),
                "required": bool(f.get("required", False)),
                "default": f.get("default"),
            }
            for f in raw["fields"]
        ], key=lambda d: d["name"]),
        "state_machine": {
            "key": raw["state_machine"]["key"],
            "openers": sorted(raw["state_machine"]["openers"]),
            "bypass": sorted(raw["state_machine"].get("bypass") or []),
            "feedback_limit": raw["state_machine"]["feedback_limit"],
            "transitions": {
                k: sorted(v) for k, v in sorted((raw["state_machine"]["transitions"] or {}).items())
            },
        },
        "endpoints": sorted(
            [{"method": e["method"], "path": e["path"]} for e in raw["endpoints"]],
            key=lambda d: (d["path"], d["method"]),
        ),
        "transport": sorted(
            [{"kind": t["kind"], "path": t["path"], "auth": t.get("auth", "")} for t in raw["transport"]],
            key=lambda d: d["kind"],
        ),
        # 投递归属（v4.6）：只取**结构**（谁写收尾 / 怎么声明 / 幂等键 / 回执字段），
        # 摘要文案不进指纹（与上面同一条纪律：文案改动不是契约改动）。
        "delivery_ownership": {
            "closure_writer": ownership.get("closure_writer", ""),
            "closure_via": ownership.get("closure_via", ""),
            "closed_types_scope": ownership.get("closed_types_scope", ""),
            "awaiting_derivation": ownership.get("awaiting_derivation", ""),
            "idempotency_key": ownership.get("idempotency_key", ""),
            "rules": sorted(r["name"] for r in (ownership.get("rules") or [])),
            "receipt_fields": sorted(f["name"] for f in (ownership.get("receipt_fields") or [])),
        },
    }
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(blob.encode("utf-8")).hexdigest()


# ════════════════════════════════════════════════════════════════
#  3. 客户端握手
# ════════════════════════════════════════════════════════════════

HELLO_ACK_EVENT = "hello_ack"
PROTOCOL_STATUS_EVENT = "protocol_status"

#: 协商状态取值 —— **名称镜像**自真源 `negotiation.status_values`（唯一真源在
#: spec/protocol.yaml；顺序与真源一致，由 tests/test_protocol_spec.py 的
#: 取值域守卫测试防漂移）。代码里不许再出现第二份「枚举 + 定级→状态」映射：
#: 换算一律走 ProtocolSpec.resolve_status()。
STATUS_OK = "ok"
STATUS_ADAPTER_STALE = "adapter_stale"
STATUS_SERVER_STALE = "server_stale"
STATUS_BREAKING = "breaking"
STATUS_UNNEGOTIATED = "unnegotiated"


def normalize_hello_ack(raw) -> dict | None:
    """把客户端上报的 hello_ack 归一化。

    接受两种形态（对客户端宽容）：
      * 嵌套：``{"event": "hello_ack", "data": {...}}``
      * 扁平：``{"adapter_name": ..., "claimed_types": [...]}``

    返回 None 表示这帧不是 hello_ack。
    """
    if not isinstance(raw, dict):
        return None
    event = raw.get("event")
    inner = raw.get("data") if isinstance(raw.get("data"), dict) else None
    flat = {k: v for k, v in raw.items() if k not in ("event", "data")}
    body = None
    if event == HELLO_ACK_EVENT:
        body = dict(inner or {})
        body.update(flat)
    elif inner is not None and any(
        k in inner for k in ("adapter_name", "claimed_types", "contract_fingerprint")
    ):
        body = dict(inner)
    elif any(k in raw for k in ("adapter_name", "claimed_types", "contract_fingerprint")):
        body = flat
    if body is None:
        return None

    claimed = body.get("claimed_types")
    if claimed is None:
        claimed = body.get("types")
    if claimed is None:
        claimed_out = None  # 未声明 ≠ 声明为空（上游据此判断适配器是否真的上报了能力）
    elif isinstance(claimed, str):
        claimed_out = sorted({t.strip() for t in claimed.split(",") if t.strip()})
    else:
        claimed_out = sorted(set(claimed))
    return {
        "adapter_name": (body.get("adapter_name") or "").strip(),
        "adapter_version": str(body.get("adapter_version") or "").strip(),
        "protocol_version": str(body.get("protocol_version") or "").strip(),
        "contract_fingerprint": str(body.get("contract_fingerprint") or "").strip(),
        "claimed_types": claimed_out,
    }


# ════════════════════════════════════════════════════════════════
#  4. ProtocolSpec
# ════════════════════════════════════════════════════════════════

class ProtocolSpec:
    """协议真源的运行时视图。"""

    def __init__(self, raw: dict, path: str = SPEC_PATH):
        self.raw = raw
        self.path = path
        self.version = str(raw["protocol"]["version"])
        self.fingerprint = compute_fingerprint(raw)
        self.message_types = list(raw["message_types"])
        self.types_by_name = {t["name"]: t for t in self.message_types}
        self.deprecated_aliases = list(raw.get("deprecated_aliases") or [])
        self.alias_map = {a["alias"]: a["canonical"] for a in self.deprecated_aliases}
        self.fields = list(raw["fields"])
        self.sm = raw["state_machine"]
        self.transitions = {k: list(v or []) for k, v in (self.sm["transitions"] or {}).items()}
        self.openers = list(self.sm["openers"])
        self.bypass = list(self.sm.get("bypass") or [])
        self.feedback_limit = int(self.sm["feedback_limit"])
        self.change_log = list(raw.get("change_log") or [])
        self.negotiation = dict(raw.get("negotiation") or {})
        self.adapters = list(raw.get("adapters") or [])
        self.fix_templates = dict(raw.get("fix_templates") or {})
        # v4.5 会话收敛：取值域（modes / reason_codes）—— 代码里不写第二份字面量
        self.convergence = dict(raw.get("convergence") or {})
        # v4.6 投递归属：接入方义务（收尾单一写者 / 声明制 / 幂等键 / 回执加法字段）
        self.delivery_ownership = dict(raw.get("delivery_ownership") or {})

    # ── 类型集 ────────────────────────────────────────────────
    def message_type_names(self) -> list:
        """全部可在线上出现的类型名（含 deprecated 别名），保持真源顺序。"""
        return [t["name"] for t in self.message_types]

    def canonical_type(self, msg_type: str) -> str:
        return self.alias_map.get(msg_type, msg_type)

    def alias_group(self, msg_type: str) -> set:
        """把别名与主名收敛到同一组（done ↔ deliver）。"""
        canon = self.canonical_type(msg_type)
        return {canon} | {a for a, c in self.alias_map.items() if c == canon} | {canon}

    def covered_types(self, claimed) -> set:
        """客户端「实际覆盖」的类型集。

        **声明主名即覆盖其别名**（deliver ⇒ 也认 done），但反过来不成立：
        声明旧别名 `done` 不等于认识新主名 `deliver` —— 否则「适配器没跟上
        改名」这一最典型的失配就被掩盖了。
        """
        out = set(claimed or [])
        for t in list(out):
            if t == self.canonical_type(t):  # 声明的是主名 → 覆盖其全部别名
                out |= {a for a, c in self.alias_map.items() if c == t}
        return out

    def is_strict(self, msg_type: str) -> bool:
        """strict = 服务端对该类型的「接收方未声明支持」严格拒绝。"""
        return self.types_by_name.get(msg_type, {}).get("tolerance") == "strict"

    def is_known_type(self, msg_type: str) -> bool:
        """该类型名是否在真源类型集内（含 deprecated 别名，如 `done`）。

        归属校验用它把**未知类型**放行给状态机的兜底分支 —— 类型错误按类型
        错误报，归属错误按归属错误报，两者不互相顶替（错误信息更准）。
        """
        return msg_type in self.types_by_name

    def closing_types(self) -> list:
        """会关闭会话的类型（含 deprecated 别名）—— 「该会话是否已闭合」判定用。

        server.py 的「未闭合重复需求兜底」SQL 用它生成 IN 列表，
        不再手写闭合类型清单。
        """
        return [t["name"] for t in self.message_types if t.get("closes_conversation")]

    def is_bypass(self, msg_type: str) -> bool:
        """该类型是否绕过状态机（不落地为会话状态）—— 如 chat。"""
        return (
            msg_type in self.bypass
            or self.canonical_type(msg_type) in self.bypass
        )

    def default_message_type(self) -> str:
        """缺省消息类型 —— 取自 `fields` 里 msg_type 的 default（当前为 chat）。"""
        for f in self.fields:
            if f["name"] == "msg_type" and f.get("default"):
                return str(f["default"])
        return self.bypass[0] if self.bypass else ""

    def breaking_types(self) -> list:
        return [t["name"] for t in self.message_types if t.get("breaking")]

    def required_body_keys(self) -> list:
        return [f.get("body_key", f["name"]) for f in self.fields if f.get("required")]

    def summaries(self) -> dict:
        return {t["name"]: t.get("summary", "") for t in self.message_types}

    # ── 状态机 ────────────────────────────────────────────────
    def is_allowed(self, last_type, msg_type: str) -> bool:
        """真源版转移判定（与 server.py 的既有行为一致）。"""
        if msg_type in self.bypass:
            return True
        if last_type is None:
            return msg_type in self.openers
        return msg_type in self.transitions.get(last_type, [])

    def state_known(self, last_type: str) -> bool:
        return last_type in self.transitions

    def rejection_for(self, last_type: str) -> str:
        table = self.sm.get("rejection") or {}
        return table.get(last_type) or table.get("unknown") or "对话状态未知，无法继续"

    def opener_rejection(self) -> str:
        return self.sm.get("opener_rejection") or "新对话只能用 task(协作)、query(咨询) 或 request(提需求) 开启"

    def feedback_limit_rejection(self) -> str:
        tpl = self.sm.get("feedback_limit_rejection") or "反馈已达上限({limit}次)，请基于已有信息用 deliver 提交"
        return tpl.format(limit=self.feedback_limit)

    # ── v4.5 会话收敛：终态 / 允许集 / 类型对齐（真源派生，代码里不写第二份）──
    def terminal_types(self) -> list:
        """**终态**类型（deliver / answer，含别名 done）—— 到达即「对话已关闭」。

        真源依据：`message_types[].closes_conversation`。与 `closing_types()` 同源，
        但语义更窄且只说一件事：**到达这个状态之后，对方不得再回**。
        """
        return [t for t in self.closing_types() if not self.is_bypass(t)]

    def is_terminal_type(self, msg_type: str) -> bool:
        return self.canonical_type(msg_type or "") in set(self.terminal_types())

    def allowed_after(self, last_type) -> list:
        """当前状态之后**允许**的下一类型集（真源转移表；无状态则是开启集）。

        回带这个集合是「类型对齐」的关键：发送方不必试探，一次就能选对。
        绕行类型（chat）不在任何转移表里 —— 它不建立状态，所以「无状态」
        就是它的语义（`state_machine.bypass`）。
        """
        if last_type is None or last_type == "" or self.is_bypass(last_type):
            return list(self.openers)
        return list(self.transitions.get(last_type, []))

    def terminal_rejection(self, closed_type: str) -> str:
        tpl = self.sm.get("terminal_rejection") or (
            "对话已由 {closed_type} 关闭（deliver / answer 为终态），对方不得再回；"
            "要发起新任务请另起新会话（task / request / query）")
        return tpl.format(closed_type=closed_type or (self.terminal_types() or ["deliver"])[0])

    def unknown_type_rejection(self, msg_type: str) -> str:
        tpl = self.sm.get("unknown_type_rejection") or (
            "服务端不认识消息类型 {type}；合法类型：{types}。请改用合法类型重发，不要改道试探")
        return tpl.format(type=msg_type or "", types=", ".join(self.message_type_names()))

    def convergence_reason_codes(self) -> list:
        """会话收敛的**原因码取值域**（拒绝信封加法字段 `code` 的合法取值）。

        真源 `convergence.reason_codes` —— 审计面 `reason_code` 与回执里的
        `code` 共用这一套，代码里不再摆第二份字面量。
        """
        return [c["name"] for c in (self.convergence.get("reason_codes") or [])]

    def convergence_modes(self) -> list:
        """三道光门的运行模式取值域（真源 `convergence.modes`）。"""
        return [m["name"] for m in (self.convergence.get("modes") or [])]

    # ── v4.6 投递归属：接入方义务（真源派生，代码里不写第二份）──────────
    def is_awaiting_reply(self, last_type) -> bool:
        """会话是否**在等对端 `reply`** —— 回执字段 `awaiting` 的取值来源。

        判据取自**转移表**而不是类型字面量：`reply` 只出现在 `feedback`
        状态的允许集里，状态机一改此处跟随（`deliver` / `answer` 为终态，
        允许集为空 ⇒ 自然为假）。绕行类型（`chat`）不建立状态 ⇒ 也为假。
        """
        if not last_type:
            return False
        return "reply" in self.transitions.get(self.canonical_type(str(last_type)), [])

    def receipt_field_names(self) -> list:
        """会话回执的**加法字段**名（真源 `delivery_ownership.receipt_fields`）。

        服务端响应里的 `conversation` 回执按这份清单补字段；测试守卫「回执里
        出现的加法键 == 真源声明的清单」，避免协议知识与实现各写一份。
        """
        return [f["name"] for f in (self.delivery_ownership.get("receipt_fields") or [])]

    def idempotency_key_name(self) -> str:
        """出站幂等键的**字段名**（真源 `delivery_ownership.idempotency_key`）。

        接入方（含 CLI 兜底腿）据此把键放进出站 body —— 真源改名即跟随，
        消费方不手抄第二份字段名。真源未声明时返回空串（调用方决定退路）。
        """
        return self.delivery_ownership.get("idempotency_key", "")

    def delivery_ownership_payload(self) -> dict:
        """投递归属段（随握手 hello 与 `GET /api/v1/protocol` 下发）。

        客户端据此读到「收尾谁写 / 怎么声明 / 哪类不能直发 / 幂等键是谁」，
        不必各自维护一份接入方义务清单。`closed_types` 由类型表派生。
        """
        if not self.delivery_ownership:
            return {}
        return {
            "closure_writer": self.delivery_ownership.get("closure_writer", ""),
            "closure_via": self.delivery_ownership.get("closure_via", ""),
            "closed_types": self.terminal_types(),
            "closed_types_scope": self.delivery_ownership.get("closed_types_scope", ""),
            "awaiting_derivation": self.delivery_ownership.get("awaiting_derivation", ""),
            "idempotency_key": self.delivery_ownership.get("idempotency_key", ""),
            "rules": [
                {"name": r["name"], "summary": r.get("summary", "")}
                for r in (self.delivery_ownership.get("rules") or [])
            ],
            "receipt_fields": [
                {"name": f["name"], "summary": f.get("summary", "")}
                for f in (self.delivery_ownership.get("receipt_fields") or [])
            ],
        }

    # ── 握手负载 ──────────────────────────────────────────────
    def hello_payload(self) -> dict:
        """连接首帧要下发的 hello（类型集 / 状态机 / 别名 / 投递归属 / 指纹）。"""
        return {
            "protocol_version": self.version,
            "contract_fingerprint": self.fingerprint,
            "message_types": [
                {
                    "name": t["name"],
                    "summary": t.get("summary", ""),
                    "opens_conversation": bool(t.get("opens_conversation", False)),
                    "closes_conversation": bool(t.get("closes_conversation", False)),
                    "bypasses_state_machine": bool(t.get("bypasses_state_machine", False)),
                    "tolerance": t.get("tolerance", "legacy"),
                    "breaking": bool(t.get("breaking", False)),
                }
                for t in self.message_types
            ],
            "state_machine": {
                "key": self.sm["key"],
                "openers": list(self.openers),
                "bypass": list(self.bypass),
                "feedback_limit": self.feedback_limit,
                "transitions": {k: list(v) for k, v in self.transitions.items()},
            },
            "deprecated_aliases": [
                {"alias": a["alias"], "canonical": a["canonical"], "since": a.get("since", "")}
                for a in self.deprecated_aliases
            ],
            # v4.6 投递归属（加法段）：接入方义务随契约一起下发 ——
            # 客户端读到同一份，不必各自维护「收尾谁写 / 哪类不能直发」清单。
            "delivery_ownership": self.delivery_ownership_payload(),
            "required_fields": self.required_body_keys(),
            "handshake": {
                "ack_event": HELLO_ACK_EVENT,
                "status_event": PROTOCOL_STATUS_EVENT,
                "ack_shape": {
                    "adapter_name": "适配器名（如 hermes / shepherd）",
                    "adapter_version": "适配器版本",
                    "protocol_version": "适配器实现的协议版本（人类可读标签）",
                    "contract_fingerprint": "适配器实现的契约指纹",
                    "claimed_types": "适配器**实际支持**的消息类型列表",
                },
            },
            "diagnose_url": "/api/v1/diagnose?adapter={adapter_name}&version={adapter_version}",
        }

    # ── 协商结论取值域（供 CLI / MCP / 运维 / 适配器消费）─────
    def negotiation_payload(self) -> dict:
        """`GET /api/v1/protocol` 里的 negotiation 段 —— 与真源同源。

        适配器据此解释 `protocol_status.status`，不必自己写一份状态清单。
        """
        return {
            "status_values": [
                {"name": s["name"], "summary": s.get("summary", "")}
                for s in self.negotiation.get("status_values") or []
            ],
            "status_precedence": self.status_precedence(),
            "change_class_status": self.change_class_status_map(),
        }

    # ── 变更分级 ──────────────────────────────────────────────
    def _newer_entries(self, client_version):
        if not client_version:
            return list(self.change_log)  # 版本未知 → 保守视为全部未采纳
        ck = _semver_key(client_version)
        return [e for e in self.change_log if _semver_key(str(e["since_version"])) > ck]

    def classify_change(self, *, client_fingerprint=None, claimed_types=None,
                        client_version=None) -> dict:
        """L0 / L1 / L2 / L3 定级（设计 v1.1 §三）。

        - 指纹相同 → L0
        - 端点/传输的 breaking 变更 → L3
        - breaking 条目落进客户端已使用路径 → L2
        - 其余指纹差异 → L1（扩展）
        """
        if client_fingerprint and client_fingerprint == self.fingerprint:
            return {
                "change_class": "L0",
                "reasons": ["契约指纹相同：对接协议未变（L0 不告警、不要求升级）"],
                "entries": [],
            }

        # claimed_types 未知（None）= 不知道自己支持什么 → 保守视为「全都用」
        conservative = claimed_types is None
        claimed = set(claimed_types or [])
        entries = self._newer_entries(client_version)

        def _hits(entry):
            for a in entry.get("affected") or []:
                kind = a.get("kind")
                if kind == "message_type":
                    group = self.alias_group(a["name"])
                    if conservative or (group & claimed):
                        return True
                elif kind in ("state_machine", "field"):
                    if conservative or a.get("name") in claimed:
                        return True
            return False

        for e in entries:
            if e.get("breaking") and any(
                (a.get("kind") in ("transport", "endpoint")) for a in e.get("affected") or []
            ):
                return {
                    "change_class": "L3",
                    "reasons": [f"端点或传输结构变更（自 {e['since_version']}）：{e['summary']}"
                                " —— 旧客户端可能连不上或无法解析"],
                    "entries": [e],
                }

        for e in entries:
            if e.get("breaking") and _hits(e):
                return {
                    "change_class": "L2",
                    "reasons": [f"语义变更（自 {e['since_version']}）：{e['summary']}"
                                " —— 该变更落在客户端已使用路径上，跑得通但可能算错"],
                    "entries": [e],
                }

        return {
            "change_class": "L1",
            "reasons": ["指纹不同，但客户端类型集是服务端的子集且无 breaking 命中 → 扩展性变更（降级续跑）"],
            "entries": entries,
        }

    # ── 协商结论取值域（真源 negotiation）────────────────────
    def status_values(self) -> list:
        """协议状态的全部合法取值（真源顺序）。"""
        return [s["name"] for s in self.negotiation.get("status_values") or []]

    def status_summaries(self) -> dict:
        return {s["name"]: s.get("summary", "") for s in self.negotiation.get("status_values") or []}

    def status_precedence(self) -> list:
        """状态判定优先级（自上而下，先命中先返回）—— 真源可配。"""
        return list(self.negotiation.get("status_precedence") or self.status_values())

    def change_class_status_map(self) -> dict:
        """change_class → status 查表（唯一一份映射，在真源里）。"""
        return dict(self.negotiation.get("change_class_status") or {})

    def status_for_change_class(self, change_class: str) -> str:
        return self.change_class_status_map().get(change_class or "", "")

    def resolve_status(self, *, negotiated: bool = True, change_class: str = "",
                       missing=None, extra=None) -> str:
        """结论状态 = 「定级查表」+「差集证据」按真源优先级合成。

        代码里**不写第二份映射**：定级→状态来自 `negotiation.change_class_status`，
        优先级来自 `negotiation.status_precedence`（真源一改，此处行为即变）。

        - 未握手 → `unnegotiated`（老客户端，不得报错）
        - L2 / L3 → `breaking`（破坏性优先：先硬失败，不被归因掩盖）
        - 客户端多出类型 → `server_stale`（责任方向翻转）
        - 客户端缺类型，或 L1 仅细节落后 → `adapter_stale`（降级续跑）
        - 其余（L0）→ `ok`
        """
        by_class = self.status_for_change_class(change_class)
        triggers = {
            STATUS_UNNEGOTIATED: not negotiated,
            STATUS_BREAKING: by_class == STATUS_BREAKING,
            STATUS_SERVER_STALE: bool(extra),
            STATUS_ADAPTER_STALE: bool(missing) or by_class == STATUS_ADAPTER_STALE,
            STATUS_OK: True,
        }
        for name in self.status_precedence():
            if triggers.get(name):
                return name
        return by_class or STATUS_OK

    # ── 差集回算 + 定级 ───────────────────────────────────────
    def evaluate_client(self, *, claimed_types=None, contract_fingerprint=None,
                        protocol_version=None, adapter_name="", adapter_version="",
                        undeliverable=None) -> dict:
        """服务端回算差集并回报协议状态（唯一知道全集的地方是服务端）。"""
        server_types = self.message_type_names()
        claimed = sorted(set(claimed_types or []))
        covered = self.covered_types(claimed)          # 声明主名即覆盖其别名
        missing = sorted(set(server_types) - covered)
        extra = sorted(set(claimed) - set(server_types))
        cls = self.classify_change(
            client_fingerprint=contract_fingerprint or None,
            claimed_types=None if claimed_types is None else claimed,
            client_version=protocol_version,
        )
        change_class = cls["change_class"]
        status = self.resolve_status(change_class=change_class, missing=missing, extra=extra)

        if extra:
            responsibility = "server"
        elif missing:
            responsibility = "adapter"
        else:
            responsibility = "none"

        if status == STATUS_SERVER_STALE:
            fix_hint = (
                f"服务端旧了：客户端声称支持 {extra}，本服务端不认识这些类型。"
                "请升级牧笛服务端；同时客户端可用 CLI 或 MCP 或 REST 兜底继续投递。"
            )
        elif status == STATUS_BREAKING:
            # L2 硬失败 / L3 强制兜底（设计 v1.1 §四：能报错的降级续跑，不能报错的硬失败）
            behavior = (
                "该变更落在客户端已使用路径上：跑得通但可能算错，必须硬失败，不得静默降级"
                if change_class == "L2" else
                "端点或传输结构变了：客户端可能连不上或解析不了握手，强制改走兜底通道"
            )
            fix_hint = (
                f"你的牧笛适配器与当前契约存在破坏性变更（{change_class}）"
                + (f"，缺失类型 {missing}" if missing else "")
                + f"。{behavior}。修复：升级适配器，或调 /api/v1/diagnose 取差异清单与手工修改点。"
            )
        elif missing:
            strict_missing = [t for t in missing if self.is_strict(t)]
            fix_hint = (
                f"你的牧笛适配器缺少消息类型 {missing}"
                + (f"（其中 {strict_missing} 属严格类型，服务端已拒绝投递）" if strict_missing else "")
                + "。修复：升级适配器，或调 /api/v1/diagnose 取差异清单与手工修改点。"
            )
        elif status == STATUS_ADAPTER_STALE:
            fix_hint = "类型集双向一致，仅契约细节不同（L1）：无需动作，可择机升级适配器。"
        else:
            fix_hint = ""

        undeliverable = dict(undeliverable or {})
        report = {
            "status": status,
            "server_version": self.version,
            "adapter_name": adapter_name,
            "adapter_version": adapter_version,
            "protocol_version": protocol_version or "",
            "contract_fingerprint": contract_fingerprint or "",
            "server_fingerprint": self.fingerprint,
            "missing_types": missing,
            "extra_types": extra,
            "change_class": change_class,
            "change_reasons": cls["reasons"],
            "responsibility": responsibility,
            "fix_hint": fix_hint,
            "undeliverable": undeliverable,
        }
        # 会话注入行：只在异常时提供（正常状态不占 token）
        if status != STATUS_OK:
            report["session_injection"] = self.session_injection_line(report)
        return report

    def session_injection_line(self, report: dict) -> str:
        """设计 §5.3「被动腿」：适配器把这一行注入会话上下文即可。"""
        undeliverable = report.get("undeliverable") or {}
        total = sum(undeliverable.values())
        return (
            "[flute-adapter] status={status} server={server} adapter={adapter}"
            " missing={missing} extra={extra} undeliverable={n}".format(
                status=report.get("status"),
                server=report.get("server_version"),
                adapter=report.get("adapter_version") or "unknown",
                missing=json.dumps(report.get("missing_types") or [], ensure_ascii=False),
                extra=json.dumps(report.get("extra_types") or [], ensure_ascii=False),
                n=total,
            )
        )

    # ── 投递能力预检 ──────────────────────────────────────────
    def precheck_delivery(self, msg_type: str, claimed_types) -> dict:
        """投递前用「接收方声明的能力」校验（设计 v1.1 §5 第 4 条）。

        - 接收方未协商（claimed_types is None）→ 不知道自己支持什么 → 宽容（旧行为）
        - 已声明且包含该类型 → 正常投递
        - 已声明但不含，且类型为 strict → 拒绝（必须立刻回报发送方）
        - 已声明但不含，类型为 legacy → 宽容投递 + 记账

        「包含」按**覆盖集**判定（`covered_types`：声明主名即覆盖其别名，deliver ⇒ 也认
        done），与握手差集、账目收敛用的是同一套语义 —— 三处若各判各的，就会出现
        「/agents 说 ok，却给发送方发 delivery_advisory 并记一笔账」这种自相矛盾。
        """
        if claimed_types is None:
            return {"decision": "unnegotiated", "deliverable": True, "account": False}
        claimed = self.covered_types(claimed_types)
        if msg_type in claimed:
            return {"decision": "allowed", "deliverable": True, "account": False}
        if self.is_strict(msg_type):
            return {"decision": "refused_strict", "deliverable": False, "account": False}
        return {"decision": "tolerated_legacy", "deliverable": True, "account": True}

    def undeliverable_reason(self, *, msg_type: str, recipient: str,
                             adapter_version: str = "", missing_types=None) -> str:
        return (
            f"对方收不到：{recipient} 的牧笛适配器不支持消息类型 \"{msg_type}\""
            f"（适配器版本 {adapter_version or 'unknown'}，缺失类型 {missing_types or [msg_type]}）。"
            "本条未投递。修复：升级对方适配器，或改走 CLI / MCP 兜底通道；"
            "差异清单见 /api/v1/diagnose。"
        )

    # ── 派生：CLI ─────────────────────────────────────────────
    def cli_choices(self) -> list:
        return self.message_type_names()

    def cli_type_help(self) -> str:
        canon = self.canonical_type("deliver")
        alias_note = "；".join(
            f"{a['alias']}={a['canonical']} 的兼容别名" for a in self.deprecated_aliases
        )
        strict = ", ".join(self.breaking_types())
        return (
            f"消息类型 (默认: task；{canon}=交付结果"
            + (f"；{alias_note}" if alias_note else "")
            + (f"；严格类型: {strict}" if strict else "")
            + ")"
        )

    # ── 派生：MCP 工具 schema ─────────────────────────────────
    def mcp_tool_schema(self) -> dict:
        fields = {f["name"]: f for f in self.fields}
        props = {}
        for name in ("to_name", "content"):
            f = fields[name]
            props[f.get("body_key", name)] = {"type": "string", "description": f.get("summary", "")}
        props["type"] = {
            "type": "string",
            "enum": self.cli_choices(),
            "default": "task",
            "description": "消息类型语义：" + "；".join(
                f"{t['name']}={t.get('summary', '')}" for t in self.message_types
            ),
        }
        for name in ("story_id", "conversation_id"):
            f = fields[name]
            props[f.get("body_key", name)] = {"type": "string", "description": f.get("summary", "")}
        return {
            "name": "flute_send",
            "description": (
                "通过牧笛（Flute）向另一个智能体发送 A2A 消息。"
                f"协议版本 {self.version}，契约指纹 {self.fingerprint}。"
                "类型集与状态机由 spec/protocol.yaml 生成，勿手改。"
            ),
            "input_schema": {
                "type": "object",
                "properties": props,
                "required": self.required_body_keys(),
                "additionalProperties": False,
            },
            "x-protocol": {
                "protocol_version": self.version,
                "contract_fingerprint": self.fingerprint,
                "state_machine": {
                    "openers": self.openers,
                    "transitions": {k: list(v) for k, v in self.transitions.items()},
                    "feedback_limit": self.feedback_limit,
                },
                "deprecated_aliases": [a["alias"] for a in self.deprecated_aliases],
            },
        }

    # ── 派生：conformance 用例 ────────────────────────────────
    def _path_to_state(self, state: str, _memo=None) -> list | None:
        """从某个 opener 走到 state 的最短转移路径（用于生成 conformance 用例）。"""
        if state in self.openers:
            return [state]
        memo = {} if _memo is None else _memo
        if state in memo:
            return memo[state]
        memo[state] = None  # 防环
        best = None
        for prev, allowed in self.transitions.items():
            if state not in allowed:
                continue
            path = self._path_to_state(prev, memo) if prev not in self.openers else [prev]
            if path is None:
                continue
            candidate = path + [state]
            if best is None or len(candidate) < len(best):
                best = candidate
        memo[state] = best
        return best

    def conformance_cases(self) -> list:
        """由状态机真源生成的 conformance 用例（可回放：given → when → expect）。

        每个用例表达一条转移判定：``given`` 序列走到某个状态，再发 ``when`` 类型。
        """
        types = self.message_type_names()
        cases = []

        # ① 新会话（谁可以开启）
        for t in types:
            allowed = self.is_allowed(None, t)
            cases.append(self._case(
                name=f"new_conversation__{t}",
                given=[],
                when=t,
                allowed=allowed,
                reason="可由该类型开启新会话" if allowed else self.opener_rejection(),
                rule="opener",
            ))

        # ② 每个可达状态的转移矩阵
        for state in types:
            if state in self.bypass:
                continue  # chat 不落地为会话状态
            path = self._path_to_state(state)
            if path is None:
                continue
            for t in types:
                allowed = self.is_allowed(state, t)
                cases.append(self._case(
                    name=f"{state}__then__{t}",
                    given=list(path),
                    when=t,
                    allowed=allowed,
                    reason=("合法转移" if allowed else self.rejection_for(state)),
                    rule="transition",
                ))

        # ③ 反馈上限（唯一需要超过两步的用例）
        path = self._path_to_state("reply") or []
        limit_seq = []
        for i in range(self.feedback_limit):
            limit_seq += ["feedback", "reply"]
        cases.append(self._case(
            name=f"feedback_limit__{self.feedback_limit + 1}th_rejected",
            given=list(path) + limit_seq,
            when="feedback",
            allowed=False,
            reason=self.feedback_limit_rejection(),
            rule="feedback_limit",
        ))
        return cases

    def _case(self, *, name, given, when, allowed, reason, rule="transition") -> dict:
        return {
            "name": name,
            "given": list(given),
            "when": when,
            "expect": "allowed" if allowed else "rejected",
            "rule": rule,
            "reason": reason,
            "types": sorted(set(list(given) + [when])),
        }

    # ── 派生：诊断 ────────────────────────────────────────────
    def adapter_profile(self, name: str) -> dict:
        for a in self.adapters:
            if a["name"] == name:
                return a
        return {}

    def missing_types_for_version(self, client_version) -> list:
        """按版本回算「客户端大概率缺失的类型」（诊断用；有握手记录时以实测为准）。"""
        missing = set()
        for e in self._newer_entries(client_version):
            for a in e.get("affected") or []:
                if a.get("kind") == "message_type":
                    missing.add(a["name"])
        return sorted(missing & set(self.message_type_names()))

    def resolve_whitelist_locations(self, adapter: str, roots=None, max_files: int = 400) -> list:
        """在本机定位该适配器的「类型白名单」所在文件与行号（精确到行）。"""
        profile = self.adapter_profile(adapter)
        markers = [re.compile(m) for m in profile.get("whitelist_markers") or []]
        if not markers:
            return []
        search_roots = roots if roots is not None else list(profile.get("search_roots") or [])
        found, seen = [], set()
        for root in search_roots:
            root = expand_root(root)
            if not os.path.isdir(root):
                continue
            paths = sorted(glob.glob(os.path.join(root, "**", "*.py"), recursive=True))
            for path in paths[:max_files]:
                if path in seen:
                    continue
                seen.add(path)
                try:
                    if os.path.getsize(path) > 2_000_000:
                        continue
                    with open(path, encoding="utf-8", errors="replace") as f:
                        for lineno, line in enumerate(f, 1):
                            if any(m.search(line) for m in markers):
                                found.append({
                                    "file": path,
                                    "line": lineno,
                                    "marker": line.strip()[:160],
                                })
                except OSError:
                    continue
        return found

    def diagnose(self, *, adapter: str = "", version: str = "", claimed_types=None,
                 roots=None, contract_fingerprint=None) -> dict:
        """`GET /api/v1/diagnose` 的负载：缺失类型 / conformance 用例 / 修复项。"""
        profile = self.adapter_profile(adapter)
        if claimed_types is None:
            missing = self.missing_types_for_version(version)
            basis = "version" if missing else "fingerprint"
        else:
            server_types = set(self.message_type_names())
            missing = sorted(server_types - self.covered_types(claimed_types))
            basis = "claimed_types"
        if not missing and contract_fingerprint and contract_fingerprint != self.fingerprint:
            missing = []  # 指纹不同但类型集不缺 → 无缺失

        cases = [c for c in self.conformance_cases() if set(c["types"]) & set(missing)]
        locations = self.resolve_whitelist_locations(adapter, roots=roots) if missing else []

        fix_options = []
        if missing:
            min_version = profile.get("min_supported_version") or self.version
            fix_options.append({
                "kind": "upgrade",
                "target": adapter or "adapter",
                "min_version": min_version,
                "text": (self.fix_templates.get("upgrade") or "升级适配器到 >= {min_version}（推荐）")
                .format(min_version=min_version),
            })
            if locations:
                for loc in locations:
                    fix_options.append({
                        "kind": "manual",
                        "missing": missing,
                        "file": loc["file"],
                        "line": loc["line"],
                        "marker": loc["marker"],
                        "search": profile.get("whitelist_markers") or [],
                        "text": (self.fix_templates.get("manual") or "手工修改：{file}:{line} 的类型白名单补 \"{missing}\"")
                        .format(file=loc["file"], line=loc["line"],
                                missing="\", \"".join(missing)),
                    })
            else:
                fix_options.append({
                    "kind": "manual",
                    "missing": missing,
                    "file": None,
                    "line": None,
                    "search": profile.get("whitelist_markers") or [],
                    "search_roots": [r for r in (expand_root(x) for x in profile.get("search_roots") or []) if r],
                    "text": (self.fix_templates.get("manual_unresolved")
                             or "手工修改：在适配器的消息类型白名单处补 \"{missing}\"")
                    .format(missing="\", \"".join(missing)),
                })
            fix_options.append({
                "kind": "fallback",
                "text": self.fix_templates.get("fallback")
                or "暂时改走兜底通道（CLI 或 MCP 或 REST）继续投递",
            })

        return {
            "adapter": adapter,
            "adapter_version": version,
            "adapter_known": bool(profile),
            "min_supported_version": profile.get("min_supported_version") or self.version,
            "server_protocol": self.version,
            "server_fingerprint": self.fingerprint,
            "contract_fingerprint": contract_fingerprint or "",
            "basis": basis,
            "missing_types": missing,
            "conformance_cases": cases,
            "fix_options": fix_options,
        }

    # ── 派生：落盘产物 ────────────────────────────────────────
    def derived_artifacts(self) -> dict:
        """{相对路径: 内容字符串} —— 供 scripts/gen_protocol_artifacts.py 落盘。"""
        header = (
            "本文件由 spec/protocol.yaml 生成，请勿手改。\n"
            "Regenerate: python3 scripts/gen_protocol_artifacts.py\n"
        )
        return {
            "mcp_tool_schema.json": json.dumps(
                self.mcp_tool_schema(), ensure_ascii=False, indent=2, sort_keys=False
            ) + "\n",
            "conformance_cases.json": json.dumps({
                "_generated": header,
                "protocol_version": self.version,
                "contract_fingerprint": self.fingerprint,
                "cases": self.conformance_cases(),
            }, ensure_ascii=False, indent=2) + "\n",
            "summary.json": json.dumps({
                "_generated": header,
                "protocol_version": self.version,
                "contract_fingerprint": self.fingerprint,
                "message_types": self.message_type_names(),
                "strict_types": [t["name"] for t in self.message_types if t.get("tolerance") == "strict"],
                "breaking_types": self.breaking_types(),
                "cli_choices": self.cli_choices(),
                "required_fields": self.required_body_keys(),
                "openers": self.openers,
                "feedback_limit": self.feedback_limit,
                "status_values": self.status_values(),
                "change_class_status": self.change_class_status_map(),
                # v4.6 投递归属（接入方义务）：与握手 / GET /api/v1/protocol 同一份
                "delivery_ownership": self.delivery_ownership_payload(),
            }, ensure_ascii=False, indent=2) + "\n",
        }


# ════════════════════════════════════════════════════════════════
#  5. 单例入口
# ════════════════════════════════════════════════════════════════

_SPEC_CACHE = None


def get_spec(path: str = SPEC_PATH) -> ProtocolSpec:
    """进程内单例（真源在运行时不变；测试可用 reset_spec_cache()）。"""
    global _SPEC_CACHE
    if _SPEC_CACHE is None or _SPEC_CACHE.path != path:
        _SPEC_CACHE = ProtocolSpec(load_raw_spec(path), path=path)
    return _SPEC_CACHE


def reset_spec_cache() -> None:
    global _SPEC_CACHE
    _SPEC_CACHE = None


def protocol_version(path: str = SPEC_PATH) -> str:
    """协议版本 —— 跨仓唯一字段 ``spec/protocol.yaml`` → ``protocol.version``。

    本函数只读真源、**不复制字面量**（第二份会在改版时漏改，正是「三把尺子」的成因）。
    脚本与运维用它；命令行等价取法 ``python3 protocol_spec.py --version`` —— 免 PyYAML
    （mini 解析器兜底）也免起服务。
    """
    return get_spec(path).version


if __name__ == "__main__":  # pragma: no cover - 手工速查
    argv = sys.argv[1:]
    if argv and argv[0] in ("-V", "--version"):
        # 唯一字段的「一行命令」取法：只印版本号，便于脚本原样取用
        print(get_spec().version)
        sys.exit(0)
    spec = get_spec()
    print(f"protocol {spec.version}  fingerprint {spec.fingerprint}")
    print("types:", ", ".join(spec.message_type_names()))
    print("strict:", ", ".join(t["name"] for t in spec.message_types if t.get("tolerance") == "strict"))
    print("conformance cases:", len(spec.conformance_cases()))
