"""接入自述 · Machine-readable onboarding

对接方是**智能体自己**：它读文档、自己配环境、自己验证，没有人坐在后台点按钮。
于是「文档」就是产品接口 —— 必须机器读得到、读得懂、照着跑得通。本模块提供两件产物，
二者**同源**：

    GET /api/v1/onboarding      ← 机器可读自述（本模块 `build()` 现算）
    .env.example                ← 同一份环境变量表的渲染（`scripts/gen_env_example.py`）

三条判据（为什么这么写）

  1. **不许手写第二份**：自述里的协议字段一律走 `protocol_spec`（真源
     `spec/protocol.yaml`），适配器版本一律走 `adapter_dist.index()`（真源是各版本目录
     里的 `manifest.json`）。本模块里没有任何协议版本字面量、没有类型清单、没有
     「哪个版本是最新」的常量 —— 那些都只有一处真源，抄一份就会漂。
  2. **环境变量表只有这一份**：`ENV_VARS` 是 `.env.example` 与自述 `env[]` 的
     唯一来源。每条都必须**在代码里真实被读取**（`tests/test_onboarding.py` 逐条
     grep 佐证）；本表里不写任何实例名、地址、密钥，只写变量名 / 默认值 / 用途。
  3. **自检项要能被机器执行**：`checks` 给的是 `{method, path, expect_status,
     expect_keys}` —— 接入方拿到就能逐个打，而不是让人去读散文。

三处不是环境变量、但接入方一定会问的东西，写在这里（`.env.example` 里也各留一句）：

  · **端口**是启动参数 `--port`（默认 8765）/ `--ws-port`（默认 8766），不是环境变量；
  · **适配器分发没有开关**：`/adapters/**` 只读、无凭据、始终开启
    （准入判据是清单白名单，见 `adapter_dist.py`）；
  · **本服务不自动加载 `.env`**：变量由启动环境注入（systemd `Environment=` /
    容器 env / shell `export`），`.env.example` 只是清单与默认值参考。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import adapter_dist
import protocol_spec

#: 自述自身与存活探针的端点（协议真源里的端点另行从 `protocol_spec` 取，不在这里抄）。
#: 这三个不在 `spec/protocol.yaml` 的 `endpoints` 段内：那段参与契约指纹，只登记
#: 「协议语义相关」的端点；自述/探针/分发是产品面，改它们不该发新版协议。
SELF_ENDPOINTS: List[Dict[str, str]] = [
    {"method": "GET", "path": "/api/v1/health",
     "summary": "存活探针：进程在、库可读（只读，无凭据）"},
    {"method": "GET", "path": "/api/v1/onboarding",
     "summary": "接入自述：协议版本 / 端点 / 适配器 / 环境变量 / 自检项（只读，无凭据）"},
    {"method": "GET", "path": "/adapters/index.json",
     "summary": "适配器版本清单（按各版本 manifest.json 现算，无凭据）"},
]

#: 环境变量表 —— `.env.example` 与自述 `env[]` 的唯一来源。
#:
#: 字段：
#:   name     变量名（逐字等于代码里 `os.environ` 读的那个字符串）
#:   group    分组（只影响 `.env.example` 的排版；自述里原样带出）
#:   required 首次启动是否**必须**由外部给（有可用默认值 ⇒ False）
#:   default  默认值（`""` = 空，即「不设就是空」；数字/字符串原样给，便于渲染）
#:   note     一句话说明：这个旋钮改变什么行为
ENV_VARS: List[Dict[str, Any]] = [
    # ── 数据与并发 ────────────────────────────────────────────────
    {
        "name": "FLUTE_DATA_DIR", "group": "数据与并发", "required": False,
        "default": "~/.shepherd-flute/data",
        "note": "数据目录：SQLite 库 flute.db、附件 files/、事件账本 events.db 都在这里",
    },
    {
        "name": "FLUTE_DB_BUSY_TIMEOUT_MS", "group": "数据与并发", "required": False,
        "default": "10000",
        "note": "单条写语句排队拿写锁的上限（毫秒）；超时回 503 db_busy（可判读、可重试），0 = 不排队",
    },
    # ── 推送延迟与回声去重 ────────────────────────────────────────
    {
        "name": "FLUTE_A2A_DELAY_SECONDS", "group": "推送延迟与回声去重", "required": False,
        "default": "12",
        "note": "智能体→智能体推送延迟（秒）：给高速乒乓踩刹车（防上下文互相污染 / token 烧穿）",
    },
    {
        "name": "FLUTE_H2A_DELAY_SECONDS", "group": "推送延迟与回声去重", "required": False,
        "default": "0",
        "note": "人→智能体推送延迟（秒）；收件方是**人**时一律走 0 档（人不等队列）",
    },
    {
        "name": "FLUTE_ECHO_WINDOW", "group": "推送延迟与回声去重", "required": False,
        "default": "12",
        "note": "内容层回声去重窗口（秒）：同发送方 + 同内容前 80 字只推一次；与推送延迟**解耦**",
    },
    {
        "name": "FLUTE_DELAY_SECONDS", "group": "推送延迟与回声去重", "required": False,
        "default": "",
        "note": "已废弃：显式设置时**同时**覆盖 A2A/H2A 两档延迟（测试归零用），新部署请用上面两个",
    },
    # ── 校验开关（三态：enforce / observe / off）──────────────────
    {
        "name": "FLUTE_OWNERSHIP_GATE", "group": "校验开关", "required": False,
        "default": "enforce",
        "note": "归属校验：点对点消息只能送给本条会话的对端；observe 只审计不拦，off 整层摘除",
    },
    {
        "name": "FLUTE_TERMINAL_GATE", "group": "校验开关", "required": False,
        "default": "enforce",
        "note": "终态收敛：deliver/answer 关闭后任何类型不得再推进（含绕行类型 chat）",
    },
    {
        "name": "FLUTE_IDEMPOTENCY", "group": "校验开关", "required": False,
        "default": "enforce",
        "note": "幂等：同一发送方重复投递同一 msg_id 只处理一次（仅给 msg_id 时生效；off 摘除）",
    },
    {
        "name": "FLUTE_TYPE_ALIGN", "group": "校验开关", "required": False,
        "default": "enforce",
        "note": "类型对齐：不认识的消息类型直接失败并列出合法类型，不给「改道试探」留口子",
    },
    # ── 事件账本与回执 ────────────────────────────────────────────
    {
        "name": "FLUTE_EVENTS_RETENTION_DAYS", "group": "事件账本与回执", "required": False,
        "default": "30",
        "note": "事件账本 events.db 保留天数（过期由巡检清理）",
    },
    {
        "name": "FLUTE_EVENTS_PRUNE_INTERVAL", "group": "事件账本与回执", "required": False,
        "default": "86400",
        "note": "事件巡检间隔（秒）",
    },
    {
        "name": "FLUTE_PROGRESS_RETENTION_DAYS", "group": "事件账本与回执", "required": False,
        "default": "7",
        "note": "工具进度事件保留天数",
    },
    {
        "name": "FLUTE_RECEIPT_EMOJI", "group": "事件账本与回执", "required": False,
        "default": "👌",
        "note": "系统回执表情（收到即回的那个）",
    },
    {
        "name": "FLUTE_RECEIPT_TTL_MINUTES", "group": "事件账本与回执", "required": False,
        "default": "10",
        "note": "回执表情自动撤销的时限（分钟）",
    },
    {
        "name": "FLUTE_REACTION_EMOJIS", "group": "事件账本与回执", "required": False,
        "default": "",
        "note": "允许用户添加的表情集（逗号分隔）；留空 = 内置集",
    },
    # ── 附件 ──────────────────────────────────────────────────────
    {
        "name": "FLUTE_MAX_FILE_BYTES", "group": "附件", "required": False,
        "default": "26214400",
        "note": "单文件上传上限（字节，默认 25MB）；超限 413，且声明长度超限时不再读体",
    },
    {
        "name": "FLUTE_MAX_ATTACHMENTS", "group": "附件", "required": False,
        "default": "5",
        "note": "一条消息最多几个附件",
    },
    {
        "name": "FLUTE_MAX_MESSAGE_ATTACH_BYTES", "group": "附件", "required": False,
        "default": "52428800",
        "note": "一条消息的附件合计上限（字节，默认 50MB）",
    },
    # ── WebSocket 连接层 ──────────────────────────────────────────
    {
        "name": "FLUTE_WS_QUEUE_RESIDENT", "group": "WebSocket 连接层", "required": False,
        "default": "1",
        "note": "常驻投递队列开关（0 = 关）",
    },
    {
        "name": "FLUTE_WS_PUSH_ALERT", "group": "WebSocket 连接层", "required": False,
        "default": "1",
        "note": "连接层告警落库开关（0 = 关）",
    },
    {
        "name": "FLUTE_WS_PING_INTERVAL", "group": "WebSocket 连接层", "required": False,
        "default": "30",
        "note": "服务端心跳间隔（秒）",
    },
    {
        "name": "FLUTE_WS_PING_TIMEOUT", "group": "WebSocket 连接层", "required": False,
        "default": "90",
        "note": "等 pong 的超时（秒）；超时即判对端失联",
    },
    {
        "name": "FLUTE_WS_IDLE_PING", "group": "WebSocket 连接层", "required": False,
        "default": "0",
        "note": "空闲时也发 ping（0 = 关，只按固定间隔发）",
    },
    {
        "name": "FLUTE_WS_PUMP_POLL", "group": "WebSocket 连接层", "required": False,
        "default": "0.1",
        "note": "WS 发送泵轮询间隔（秒）——越小越即时、越费 CPU",
    },
    {
        "name": "FLUTE_WS_REPLAY_TTL_HOURS", "group": "WebSocket 连接层", "required": False,
        "default": "1",
        "note": "待投补投时效（小时）；<=0 摘除补投（断连期间的消息不再补）",
    },
    {
        "name": "FLUTE_WS_BACKLOG_MAX_AGE", "group": "WebSocket 连接层", "required": False,
        "default": "1800",
        "note": "待投堆积判据之一：滞留超过多少秒算堆积（0 = 不按时间判）",
    },
    {
        "name": "FLUTE_WS_BACKLOG_MAX_COUNT", "group": "WebSocket 连接层", "required": False,
        "default": "5",
        "note": "待投堆积判据之二：待投条数超过多少算堆积（0 = 不按条数判）",
    },
    {
        "name": "FLUTE_WS_BACKLOG_SWEEP_INTERVAL", "group": "WebSocket 连接层", "required": False,
        "default": "60",
        "note": "堆积巡检间隔（秒）",
    },
    {
        "name": "FLUTE_WS_BACKLOG_ALERT_COOLDOWN", "group": "WebSocket 连接层", "required": False,
        "default": "1800",
        "note": "同一堆积告警的冷却（秒），防刷屏",
    },
    {
        "name": "FLUTE_WS_SYNC_WAIT", "group": "WebSocket 连接层", "required": False,
        "default": "1.0",
        "note": "同步发送等对端落地的上限（秒）",
    },
    {
        "name": "FLUTE_WS_ALERT_DEDUP", "group": "WebSocket 连接层", "required": False,
        "default": "1",
        "note": "告警去重开关（0 = 关）",
    },
    # ── 注册与日志 ────────────────────────────────────────────────
    {
        "name": "FLUTE_INVITE_CODE", "group": "注册与日志", "required": False,
        "default": "",
        "note": "注册邀请码（逗号分隔多个；也可放仓库根 .invite_code，一行一个）；留空 = 只有 admin token 能注册",
    },
    {
        "name": "FLUTE_INVITE_ISSUER_TOKEN", "group": "注册与日志", "required": False,
        "default": "",
        "note": "一次性邀请签发凭据：只允许调用 /api/v1/invites*；留空 = invite 路由关闭（403）；不得与 admin token 相同",
    },
    {
        "name": "FLUTE_LOG_DEBUG", "group": "注册与日志", "required": False,
        "default": "0",
        "note": "调试日志开关（1 开）；日志前缀与级别判据见 docs/delivery-reliability.md §六",
    },
]

#: 分组顺序（`.env.example` 的排版次序；自述里也按这个顺序出 `env[]`）
GROUP_ORDER: List[str] = [
    "数据与并发",
    "推送延迟与回声去重",
    "校验开关",
    "事件账本与回执",
    "附件",
    "WebSocket 连接层",
    "注册与日志",
]

#: 自检项 —— 接入方拿到就能逐个打（`expect_keys` 是响应体必须带的键）。
CHECKS: List[Dict[str, Any]] = [
    {
        "name": "liveness", "method": "GET", "path": "/api/v1/health",
        "expect_status": 200, "expect_keys": ["ok", "protocol_version"],
        "expect": "ok=true，且 protocol_version 与本自述的 protocol_version 相等",
    },
    {
        "name": "contract", "method": "GET", "path": "/api/v1/protocol",
        "expect_status": 200,
        "expect_keys": ["protocol_version", "contract_fingerprint", "message_types", "state_machine"],
        "expect": "protocol_version / contract_fingerprint 与自述一致（不一致 ⇒ 对端不是这台服务）",
    },
    {
        "name": "adapter-index", "method": "GET", "path": "/adapters/index.json",
        "expect_status": 200, "expect_keys": ["adapters"],
        "expect": "adapters[].latest 与本自述 adapters[].latest 一致（分发源可用）",
    },
    {
        "name": "adapter-diagnose", "method": "GET",
        "path": "/api/v1/diagnose?adapter={adapter}&version={version}",
        "expect_status": 200,
        "expect_keys": ["adapter_known", "basis", "missing_types", "conformance_cases", "fix_options"],
        "expect": "adapter_known=true 且 missing_types / conformance_cases 为空 ⇒ 契约一致；"
                  "非空 ⇒ 按 fix_options 逐条修（升级 / 改白名单 / 兜底）。"
                  "fix_options 里可能只有一条 kind=handshake（version_too_old=true：传入版本低于变更日志"
                  "覆盖起点，建议改按握手实测声明判定）—— 那不算契约不一致",
    },
]


def env_entries() -> List[Dict[str, Any]]:
    """按 `GROUP_ORDER` 排好序的环境变量条目（副本，调用方可随意改）。"""
    rank = {name: i for i, name in enumerate(GROUP_ORDER)}
    ordered = sorted(ENV_VARS, key=lambda e: (rank.get(e["group"], len(rank)), e["name"]))
    return [dict(entry) for entry in ordered]


def endpoints_payload(spec: Optional[protocol_spec.ProtocolSpec] = None) -> Dict[str, Any]:
    """端点表：`{path: {method: summary}}`。

    协议语义相关的端点**取自真源** `spec/protocol.yaml` 的 `endpoints` 段（那条路径
    在仓库里只有一份），自述/探针/分发三条从 `SELF_ENDPOINTS` 来 —— 同一 path 上
    有多个方法时合并（例如 `/api/v1/agents` 的 GET 与 POST）。
    """
    spec = spec or protocol_spec.get_spec()
    out: Dict[str, Dict[str, str]] = {}
    for item in SELF_ENDPOINTS + list(spec.raw.get("endpoints") or []):
        path = str(item.get("path") or "")
        method = str(item.get("method") or "").upper()
        if not path or not method:
            continue
        out.setdefault(path, {})[method] = str(item.get("summary") or "")
    return out


def adapters_payload(index: Optional[Dict[str, Any]] = None,
                     spec: Optional[protocol_spec.ProtocolSpec] = None) -> List[Dict[str, Any]]:
    """适配器条目：`latest` / `install` 全部由分发清单现算。

    `min_supported` 取自协议真源 `adapters[].min_supported_version` —— 兼容下限是
    **协议**的属性，不是分发目录的属性，所以不从 `manifest.json` 猜。
    """
    spec = spec or protocol_spec.get_spec()
    index = index if index is not None else adapter_dist.index()
    mins = {
        str(a.get("name") or ""): str(a.get("min_supported_version") or "")
        for a in spec.adapters
    }
    out: List[Dict[str, Any]] = []
    for item in list(index.get("adapters") or []):
        name = str(item.get("name") or "")
        latest = str(item.get("latest") or "")
        versions = [str(v) for v in (item.get("versions") or [])]
        if not name or not latest:
            continue
        entry: Dict[str, Any] = {
            "name": name,
            "latest": latest,
            "versions": versions,
            "install": f"/adapters/{name}/{latest}/install.sh",
            "manifest": f"/adapters/{name}/{latest}/manifest.json",
            "min_supported": mins.get(name, ""),
        }
        # 协议区间取自该版本清单（清单是版本属性的唯一真源；读不到就留空，不猜）
        try:
            manifest = adapter_dist.load_manifest(name, latest)
            entry["protocol_min"] = str(manifest.get("protocol_min") or "")
            entry["protocol_max"] = str(manifest.get("protocol_max") or "")
        except adapter_dist.AdapterError:
            entry["protocol_min"] = ""
            entry["protocol_max"] = ""
        out.append(entry)
    return out


def build(spec: Optional[protocol_spec.ProtocolSpec] = None,
          index: Optional[Dict[str, Any]] = None,
          adapters: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """`GET /api/v1/onboarding` 的响应体 —— **每次现算**，不留缓存、不留静态副本。"""
    spec = spec or protocol_spec.get_spec()
    adapters = adapters if adapters is not None else adapters_payload(index=index, spec=spec)
    return {
        "service": "flute",
        "protocol_version": spec.version,
        "contract_fingerprint": spec.fingerprint,
        "min_adapter": {
            str(a.get("name") or ""): str(a.get("min_supported_version") or "")
            for a in spec.adapters
        },
        "endpoints": endpoints_payload(spec=spec),
        "adapters": adapters,
        "env": env_entries(),
        "checks": [dict(c) for c in CHECKS],
        "docs": {
            "onboarding": "docs/ONBOARDING.md",
            "adapter_distribution": "docs/adapter-distribution.md",
            "protocol": "docs/protocol.md",
        },
        "notes": [
            "端口是启动参数而非环境变量：--port（默认 8765）/ --ws-port（默认 8766）",
            "适配器分发没有开关：/adapters/** 只读、无凭据、始终开启",
            "本服务不自动加载 .env：变量由启动环境注入（systemd Environment= / 容器 env / shell export）",
        ],
    }


_ENV_EXAMPLE_HEADER = """\
# ════════════════════════════════════════════════════════════════════
#  牧笛 · Flute Post — 环境变量样例 / environment example
#
#  这是**清单与默认值**，不是可用配置：本服务不自动加载 .env，
#  变量由启动环境注入（systemd Environment= / 容器 env / shell export）。
#  要用哪条就解注释那一行；等号后是默认值，不设即按它跑。
#
#  端口不是环境变量：--port（默认 8765）/ --ws-port（默认 8766）
#  适配器分发没有开关：/adapters/** 只读、无凭据、始终开启
#
#  生成器：python3 scripts/gen_env_example.py（--check 只校验漂移）
#  机器可读版：GET /api/v1/onboarding → env[]
# ════════════════════════════════════════════════════════════════════
"""


def render_env_example() -> str:
    """`.env.example` 的完整文本 —— 由 `ENV_VARS` 渲染，不手写第二份。"""
    lines: List[str] = [_ENV_EXAMPLE_HEADER]
    current_group = ""
    for entry in env_entries():
        group = str(entry["group"])
        if group != current_group:
            current_group = group
            lines.append("")
            lines.append(f"# ── {group} " + "─" * max(4, 56 - len(group)))
        lines.append(f"# {entry['note']}")
        default = str(entry["default"])
        lines.append(f"# 默认：{default if default else '（空）'}")
        lines.append(f"# {entry['name']}={default}")
    lines.append("")
    return "\n".join(lines)


def health() -> Dict[str, Any]:
    """存活探针的响应体：进程在 + 库可读（一次 `SELECT 1`，不碰业务表）。

    `ok=false` 时路由层给 503 —— 「进程活着但库打不开」和「进程没了」对调用方是
    两件事，状态码要能区分（数据目录权限就是这个失败面最常见的成因）。
    """
    spec = protocol_spec.get_spec()
    payload: Dict[str, Any] = {
        "ok": True,
        "service": "flute",
        "protocol_version": spec.version,
        "db": "ok",
    }
    try:
        import db as db_module  # 延迟导入：db 在 import 时就定 DB_DIR

        conn = db_module.get_connection()
        try:
            conn.execute("SELECT 1").fetchone()
        finally:
            conn.close()
    except Exception as exc:  # pragma: no cover - 只在不健康的环境里走到
        payload["ok"] = False
        payload["db"] = f"error: {type(exc).__name__}"
    return payload
