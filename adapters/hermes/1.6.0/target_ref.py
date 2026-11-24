"""牧笛 Hermes 适配器 · 原生目标解析（`flute:<ref>` 的 parser / validator）

为什么需要这两个 hook
    Hermes 的 `tools/send_message_targets.resolve_send_target` 只在**插件自带 parser**
    时才知道平台自有语法；没有 parser 就只查 `channel_directory.json`，而目录是
    「连过网之后」才有的快照 ⇒ 冷启动进程（cron / kanban worker / 刚装完没连过网）
    必然 `Could not resolve`。本模块就是那条**不依赖目录、不依赖网络**的解析契约。

设计原则
  1) **只认无歧义形状**，有歧义的返回 None 交给目录解析 —— 因为
     `resolve_send_target` 一旦拿到非 None 就直接返回，**不再查目录**。
     所以 parser 抢认「裸名」会打断 `flute:<显示名>` 这条既有能力。
  2) parser 的输出必须**恰好**是 `adapter.split_target()` 能正确路由的 chat_id：
     `dm:` / 频道 → 频道端点；一个冒号的 agent_id → `/messages/to`。
     频道名里带冒号，只有 `channel:` 前缀能表达（路由同步支持，见 adapter.split_target）。
  3) 纯函数、无 IO、不联网：validator 每次发送都会被调到，多一次 RTT 是不可接受的，
     离线也必须能判形状。

语法（1.6.0 契约）

    flute                               home channel（不传 ref，走既有兜底）
    flute:dm:<...>                      DM 频道 id 原样透传（可带 :conv-xxx 话题后缀）
    flute:<framework>:<agent>           恰好一个冒号 ⇒ 对端 agent id
    flute:agent:<id> / flute:peer:<id>  对端显式写法（id 里冒号数量不限）
    flute:channel:<name>                频道显式写法（名字可含冒号，router 剥前缀）
    flute:<无冒号的名字>                返回 None，交目录（显示名 / 频道别名）
    其余（两个以上冒号且非 dm: / channel: / agent: / peer:）返回 None，最终由 Hermes 明确报错
"""

from __future__ import annotations

from typing import Optional, Tuple

#: 频道显式前缀。**router 与 parser 共用这一份**（adapter.split_target 直接引用它）——
#: 两处各写一个 `"channel:"` 正是「放行了但送错端点」的成因，不允许复制。
CHANNEL_PREFIX = "channel:"

#: 对端显式前缀。同样被 router 引用（剥前缀后才是对端 wire id）。
PEER_PREFIXES = ("agent:", "peer:")

#: 私聊频道前缀（服务端形态：`dm:<agent-a>:<agent-b>[:conv-xxx]`）
DM_PREFIX = "dm:"


def parse_target_ref(ref: str) -> Optional[Tuple[str, Optional[str]]]:
    """`flute:` 之后的 <ref> → ``(chat_id, None)``；None = 不认（交给目录解析）。

    返回的 chat_id 可能带显式前缀（`channel:` / `agent:` / `peer:`），由
    `adapter.split_target()` 在发送入口归一化成服务端认识的 wire id。
    """
    text = (ref or "").strip()
    if not text:
        return None

    # ① 显式频道：channel:<name>，名字允许含冒号（router 负责剥前缀）
    if text.startswith(CHANNEL_PREFIX):
        name = text[len(CHANNEL_PREFIX):].strip()
        return (CHANNEL_PREFIX + name, None) if name else None

    # ② 显式对端：agent:<id> / peer:<id>
    for prefix in PEER_PREFIXES:
        if text.startswith(prefix):
            agent_id = text[len(prefix):].strip()
            if not agent_id:
                return None
            # 统一成 wire 形态：id 自带冒号就直接用；否则补 `peer:` 免得 router
            # 把一个无冒号的 id 当成频道名（`peer:` 只是路由标记，发送前会被剥掉）。
            return (agent_id if ":" in agent_id else f"peer:{agent_id}", None)

    # ③ DM 频道 id：dm:... 原样透传（可带 :conv-xxx 话题后缀）
    if text.startswith(DM_PREFIX):
        return (text, None) if len(text) > len(DM_PREFIX) else None

    # ④ 恰好一个冒号 ⇒ 对端 agent_id（<framework>:<agent>）
    if text.count(":") == 1:
        return (text, None)

    # ⑤ 2 个以上冒号且非 dm: ⇒ 歧义，不猜（最终由 Hermes 明确报错）
    if ":" in text:
        return None

    # ⑥ 无冒号 ⇒ 不抢认：交给目录（显示名 / 频道别名）
    return None


def validate_target_ref(chat_id: str) -> "bool | str":
    """`validate_target_ref_fn`：只判形状，不联网、不判存在。True 接受 / str 拒绝原因。"""
    text = (chat_id or "").strip()
    if not text:
        return "牧笛目标为空"
    if text != chat_id:
        return "牧笛目标两端不允许空白"
    if any(ch.isspace() for ch in text):
        return "牧笛目标不能含空白"
    if text in {"flute", DM_PREFIX, CHANNEL_PREFIX, *PEER_PREFIXES}:
        return f"'{text}' 不是可发送目标（home channel 用裸 target='flute'）"
    if len(text) > 256:
        return "牧笛目标过长（>256）"
    return True
