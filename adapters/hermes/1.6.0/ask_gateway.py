"""牧笛「提问-作答」原语（挂起 / 恢复 / 预算）—— `feedback` ⇄ `reply` 的**回合内**闭合。

协议真源：牧笛仓库 `docs/protocol.md` §6.4「提问-作答：框架原语，不是一条消息」；
适配器侧约定：`shepherd-flow/docs/design/flute-adapter.md` §3.5。

判据 —— `feedback` **不是**「模型自己发一条消息、回合随即结束」，而是框架原语：

  1. **发起** —— 框架把提问以 `feedback` 发出（受 `feedback` 次数上限约束）
  2. **挂起** —— 该回合挂起，等对端 `reply`
  3. **恢复** —— `reply` 到达 ⇒ **恢复同一回合**，答案作为工具结果返回，模型继续
  4. **降级** —— 等待有**预算**；到点 ⇒ 返回超时结果、回合继续、模型可改判；
     🚫 **不得无限挂起**（对端离线或很慢是常态）

与人类渠道既有的提问机制（渲染选项 → 阻塞 → 恢复同一回合 → 超时语义）**同构**，
因此**复用本仓既有的两件机制，本模块不新造**：

  · `tools/clarify_gateway.py` 的形状 —— agent 在**工作线程**里跑工具、事件循环照常收帧；
    提问登记在模块级表里，agent 线程阻塞在 `threading.Event` 上，直到解铃或到点。
    （与 clarify 的唯一差别是**谁解铃**：那边是用户 / 按钮回调，这里是牧笛入站 `reply` 帧。）
  · `tools/approval_human_wait.py::human_wait_window` —— 本仓唯一「把**可验证的等待**
    从工具批次死线里排除」的实现。本等待正是那种等待（可验证地被外部输入卡住、有预算
    上界）：不排除的话，默认 600s 的预算会被默认 420s 的工具批次死线先杀掉（见下）。

进程级状态（与 clarify 同款）：一个进程可能服务多个 profile，因此每条登记都带
`agent_id`，匹配一律以 `(agent_id, peer[, conversation_id])` 为键 —— 不跨实例串线。

`peer` 是**同一个对端的两种写法**：登记腿（`tools.py::_flute_ask`）写的是发送腿解析出的
**目的地**（对 `flute:<agent_id>` 目标即服务端给的 DM 频道号 `dm:<某端>:<另一端>`），而
解铃腿（入站 `reply`）给的是**裸 agent id**（`hermes:other-agent`）。两条腿各写一半，
不做归一化 ⇒ `e.peer == peer` 恒假 ⇒ 空等满预算（2026-10-06 真机缺陷）。
键空间归一到「对端 agent id」由 `_canonical_peer` 一处完成（登记项**原样保留**目的地，
便于观测），详见该函数。

预算上界（为什么是 720s）：工具批次死线的默认值是 420s，而 `human_wait_window` 对单次
窗口的贡献有上限 `approvals.timeout + 60s`（默认 360s）⇒ 本等待能被死线容忍的墙钟上限
≈ 780s。预算夹在 720s 以内 ⇒ 「承诺等多久」永远兑现得了；再往上加只会让工具层在预算
到点**之前**被判超时（那才是真正的「无限挂起」反面）。
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

#: 默认预算 = 设计 §3.5 的「默认 10 分钟，可配」
ASK_TIMEOUT_DEFAULT = 600.0
#: 预算夹取区间（上界见模块头「预算上界」）
ASK_TIMEOUT_MIN = 1.0
ASK_TIMEOUT_MAX = 720.0
#: 同时在等的提问数上限（有界：由**并发回合数**喂养，绝不无界增长）
ASK_ENTRY_MAX = 64

#: `wait_for_answer` 的三类终局（+ 被取消 / 未知）
STATE_ANSWERED = "answered"
STATE_TIMEOUT = "timeout"
STATE_INTERRUPTED = "interrupted"
STATE_CANCELLED = "cancelled"
STATE_UNKNOWN = "unknown"

#: 取消原因（进 `AskEntry.cancelled`，人类可读；不猜、不从正文推断）
CANCEL_TURN_INTERRUPTED = "turn_interrupted"
CANCEL_ADAPTER_GONE = "adapter_disconnected"
CANCEL_SEND_FAILED = "send_failed"
#: v1.7: 发送**成功了但那条不是提问型**（类型被改写 / 被适配器跳过 = 零出口）——
#: 对端不欠 `reply` ⇒ 挂起等于等一个永远不会来的答复（「幻影 ask」，见 tools.py::_flute_ask）
CANCEL_NOT_ASKED = "not_asked_as_declared_type"


@dataclass
class AskEntry:
    """一条待答的提问（一次 `feedback` 的登记项）。"""

    ask_id: str
    agent_id: str
    peer: str
    conversation_id: str
    question: str
    budget: float
    turn: str = ""
    session_key: str = ""
    question_msg_id: str = ""
    asked_at: float = 0.0            # epoch（台账）
    registered_at: float = 0.0       # monotonic（算等待时长）
    event: threading.Event = field(default_factory=threading.Event)
    answer: Optional[str] = None
    answer_msg_id: str = ""
    resolved_at: Optional[float] = None
    cancelled: str = ""

    @property
    def waited_s(self) -> float:
        end = self.resolved_at if self.resolved_at is not None else time.monotonic()
        return max(0.0, end - self.registered_at)

    def snapshot(self) -> Dict[str, Any]:
        """只读快照（可查）：答「谁在等、等谁、等了多久、等的是什么」。"""
        return {
            "ask_id": self.ask_id,
            "agent_id": self.agent_id,
            "peer": self.peer,
            "conversation_id": self.conversation_id,
            "turn": self.turn,
            "budget_s": self.budget,
            "waited_s": round(self.waited_s, 3),
            "question_chars": len(self.question or ""),
            "question_preview": (self.question or "")[:60].replace("\n", " "),
            "answered": self.answer is not None,
            "cancelled": self.cancelled,
        }


_lock = threading.RLock()
#: ask_id → entry（插入序 = 登记序；解铃/到点即出队 ⇒ 表小而有界）
_entries: "Dict[str, AskEntry]" = {}


# ── 登记 / 查找 / 解铃 ──────────────────────────────────────────────────────


def register(
    *,
    agent_id: str,
    peer: str,
    conversation_id: str = "",
    question: str = "",
    budget: float = ASK_TIMEOUT_DEFAULT,
    turn: str = "",
    session_key: str = "",
) -> AskEntry:
    """登记一条待答提问（**发出之前**登记 —— 快到的 reply 不会被漏掉）。

    有界：超出 `ASK_ENTRY_MAX` 时淘汰**最旧**的登记项（它已经在等了、且不可能是本条）——
    「记不下」不得变成「无声丢弃」：被淘汰者由调用方按超时降级（留痕）。
    """
    entry = AskEntry(
        ask_id=uuid.uuid4().hex[:16],
        agent_id=str(agent_id or ""),
        peer=str(peer or ""),
        conversation_id=str(conversation_id or ""),
        question=str(question or ""),
        budget=float(budget or ASK_TIMEOUT_DEFAULT),
        turn=str(turn or ""),
        session_key=str(session_key or ""),
        asked_at=time.time(),
        registered_at=time.monotonic(),
    )
    with _lock:
        while len(_entries) >= max(1, int(ASK_ENTRY_MAX)):
            oldest = next(iter(_entries))
            dropped = _entries.pop(oldest, None)
            if dropped is not None:
                dropped.cancelled = "table_full"
                dropped.event.set()
                logger.warning(
                    "[flute] 待答提问表已满（%d）⇒ 淘汰最旧的一条：ask=%s peer=%s",
                    ASK_ENTRY_MAX, dropped.ask_id, dropped.peer,
                )
        _entries[entry.ask_id] = entry
    logger.info(
        "[flute] 提问已发出并**挂起**（framework ask primitive）：ask=%s to=%s "
        "conversation=%s budget=%.0fs turn=%s",
        entry.ask_id, entry.peer, entry.conversation_id or "(未知)", entry.budget, entry.turn or "-",
    )
    return entry


def note_question_msg_id(ask_id: str, msg_id: str) -> None:
    """回填出站提问的幂等键（发送成功后才知道；只填充，不改任何判定）。"""
    if not msg_id:
        return
    with _lock:
        entry = _entries.get(str(ask_id))
        if entry is not None:
            entry.question_msg_id = str(msg_id)


def note_conversation_id(ask_id: str, conversation_id: str) -> None:
    """回填会话号（服务端在出站回执里给的**权威**值；只填充，不改任何判定）。"""
    value = str(conversation_id or "")
    if not value:
        return
    with _lock:
        entry = _entries.get(str(ask_id))
        if entry is not None and not entry.conversation_id:
            entry.conversation_id = value


def _canonical_peer(peer: str, agent_id: str) -> str:
    """把「对端」折到**同一键空间**（对端 agent id）—— 登记腿与解铃腿写法不同名。

    两条腿写的是同一个事实的两种写法（见模块头）：登记腿对 `flute:<agent_id>` 目标拿到的是
    服务端解析出的**DM 频道号**（`dm:<某端>:<另一端>`），解铃腿（入站 `reply`）拿到的是
    发送方的**裸 agent id**。只有折到同一空间才可能匹配 —— 否则恒不匹配（真机缺陷：
    `ask` 每次空等满预算，见模块头）。

    折叠规则（**只认形状，不发明归属**）：
      · 非 `dm:` 前缀 ⇒ **原样返回**（裸 agent id / 频道名 / 未知形状一律不动）；
      · `dm:` 且恰好 5 段（`dm:<fw>:<agent>:<fw>:<agent>`，两端都非空）⇒ 取**不是本实例
        （`agent_id`）的那一端**；两端里认不出本实例 ⇒ **原样返回**（宁可不错配，也不发明
        归属：本实例不可辨时无从知道哪端是对端）。
      · 其余形状（段数不对 / 空段）⇒ 原样返回。

    幂等：已是对端 agent id 的入参折叠后不变 ⇒ 同一条登记无论被折几次都是同一个键。
    """
    value = str(peer or "")
    if not value.startswith("dm:"):
        return value
    parts = value.split(":")
    if len(parts) != 5 or not all(parts[1:]):
        return value
    side_a, side_b = f"{parts[1]}:{parts[2]}", f"{parts[3]}:{parts[4]}"
    me = str(agent_id or "")
    if me == side_a:
        return side_b
    if me == side_b:
        return side_a
    return value


def _match_locked(agent_id: str, peer: str, conversation_id: str) -> Optional[AskEntry]:
    """在锁内挑出「本条入站该解铃的那一条」。

    两级判据，**先精确后兜底**（不发明归属）：
      ① 会话归属已知 ⇒ 只认**同一会话**的待答（同对端另一个会话的 reply 不得串线）；
         本会话无待答 ⇒ 只退到**会话未知**（`conversation_id == ""`）的那条，
         绝不退到「另一个已知会话」的待答（那是在发明归属）。
      ② 会话未知（入站没带会话号）⇒ 退到**对端**兜底，取最旧的一条。
    已被解铃/取消的条目一律不算（同一条 reply 绝不消费两次）。

    **对端**先经 `_canonical_peer` 归一（登记腿写 DM 频道号、解铃腿写裸 agent id —— 同一
    对端两种写法）后才比较；`agent_id` 的实例判据**先于并独立于**归一化（不跨实例串线）。
    """
    peer_key = _canonical_peer(peer, agent_id)
    candidates = [
        e for e in _entries.values()
        if e.agent_id == agent_id
        and _canonical_peer(e.peer, agent_id) == peer_key
        and not e.event.is_set()
    ]
    if not candidates:
        return None
    conv = str(conversation_id or "")
    if not conv:
        return candidates[0]
    for entry in candidates:
        if entry.conversation_id == conv:
            return entry
    return next((e for e in candidates if not e.conversation_id), None)


def resolve(
    *,
    agent_id: str,
    peer: str,
    conversation_id: str = "",
    answer: str = "",
    msg_id: str = "",
) -> Optional[AskEntry]:
    """对端 `reply` 到达 ⇒ 解铃（返回被解的那一条；没有待答 ⇒ None，调用方照旧路由）。

    由**入站读循环**调用（适配器），agent 线程阻塞在 `wait_for_answer` 上 —— 两侧只通过
    本表与 `threading.Event` 交接，不共享任何其它状态。
    """
    answer = str(answer or "")
    with _lock:
        entry = _match_locked(
            str(agent_id or ""), str(peer or ""), str(conversation_id or "")
        )
        if entry is None:
            return None
        entry.answer = answer
        entry.answer_msg_id = str(msg_id or "")
        entry.resolved_at = time.monotonic()
        entry.event.set()
        return entry


def wait_for_answer(
    ask_id: str, *, timeout: Optional[float] = None, session_key: Optional[str] = None
) -> Tuple[str, Optional[str]]:
    """阻塞等作答；返回 `(state, answer)`。

    `state` ∈ {`answered`（拿到答案）| `timeout`（预算到点 ⇒ 降级）|
    `interrupted`（回合被 /stop 等中断）| `cancelled`（网关断连 / 表满等）| `unknown`}。

    轮询切片（1s）+ 心跳 + 中断检查，三条**都是**必须的：
      · 1s 切片 ⇒ `/stop` 在 ~1s 内落地（不等整段预算）；
      · `activity_heartbeat` ⇒ 网关的**不活动看门狗**不会在等待期间把 agent 判死；
      · `human_wait_window` ⇒ 工具批次死线把这段**可验证的等待**排除在外（见模块头）。
    终局一律出队（同 clarify：不管什么原因结束，登记项都不留）。
    """
    with _lock:
        entry = _entries.get(str(ask_id))
    if entry is None:
        return STATE_UNKNOWN, None

    budget = entry.budget if timeout is None else float(timeout)
    deadline = time.monotonic() + max(0.0, budget)
    heartbeat = _activity_heartbeat("waiting for Flute reply")
    try:
        with _human_wait_window(session_key or entry.session_key or None):
            while True:
                if _is_interrupted():
                    cancel(entry.ask_id, reason=CANCEL_TURN_INTERRUPTED)
                    return STATE_INTERRUPTED, None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    entry.resolved_at = time.monotonic()
                    _drop(entry.ask_id)
                    return STATE_TIMEOUT, None
                if entry.event.wait(timeout=min(1.0, remaining)):
                    break
                heartbeat()
    except Exception:  # 等待机制本身出问题不得把回合变成异常
        logger.debug("[flute] 提问等待异常（按降级处理）", exc_info=True)
        _drop(entry.ask_id)
        return STATE_CANCELLED, None

    entry.resolved_at = entry.resolved_at or time.monotonic()
    _drop(entry.ask_id)
    if entry.answer is not None:
        return STATE_ANSWERED, entry.answer
    # 已解铃但没有答案 ⇒ 取消（表满 / 网关断连 / 回合被中断后由 cancel 解铃）
    return STATE_CANCELLED, None


def cancel(ask_id: str, *, reason: str = "") -> bool:
    """取消并解铃（`/stop`、网关断连、发送失败）。False = 未知 / 已了结。

    出队与解铃同一步：解除阻塞的线程持有 entry 引用，不依赖表里还有它。
    """
    with _lock:
        entry = _entries.get(str(ask_id))
        if entry is None:
            return False
        if entry.event.is_set():
            _entries.pop(entry.ask_id, None)
            return False
        entry.cancelled = str(reason or "")
        entry.resolved_at = time.monotonic()
        entry.event.set()
        _entries.pop(entry.ask_id, None)
    logger.info("[flute] 提问等待被取消：ask=%s reason=%s", ask_id, reason or "-")
    return True


def cancel_all(*, agent_id: str = "", reason: str = "") -> int:
    """取消某实例（或全部）在等的提问 —— 适配器断连 / 会话拆除时调用，返回条数。

    不做这一步的后果：代理线程会在**预算到点之前**一直占着一个回合，等一个永远不会
    再到达的 reply（网关断连后没有入站读循环了）。
    """
    with _lock:
        targets = [
            e.ask_id for e in _entries.values()
            if not agent_id or e.agent_id == agent_id
        ]
    return sum(1 for ask_id in targets if cancel(ask_id, reason=reason or CANCEL_ADAPTER_GONE))


def pending(
    *, agent_id: str = "", peer: str = "", conversation_id: str = ""
) -> Optional[AskEntry]:
    """当前是否有人在等这条会话的答复（只读；已被取消/解铃的不算）。

    `peer` 与解铃腿同一键空间（经 `_canonical_peer` 归一）—— 传 DM 频道号或裸 agent id
    都找得到同一条待答，问的人不必知道登记腿当时写的是哪种写法。
    """
    peer_key = _canonical_peer(peer, agent_id) if peer else ""
    with _lock:
        for entry in _entries.values():
            if entry.event.is_set():
                continue
            if agent_id and entry.agent_id != agent_id:
                continue
            if peer and _canonical_peer(entry.peer, agent_id) != peer_key:
                continue
            if conversation_id and entry.conversation_id != conversation_id:
                continue
            return entry
    return None


def has_pending(*, agent_id: str = "", peer: str = "") -> bool:
    """该实例（可选：该对端）是否正在等答复 —— 适配器侧「待答可见面」的判据。"""
    return pending(agent_id=agent_id, peer=peer) is not None


def snapshot(*, agent_id: str = "") -> List[Dict[str, Any]]:
    """待答面快照（只读，可查）：谁在等、等谁、等了多久、问的是什么。"""
    with _lock:
        entries = [
            e for e in _entries.values()
            if not e.event.is_set() and (not agent_id or e.agent_id == agent_id)
        ]
    return [e.snapshot() for e in entries]


def clear() -> int:
    """清空全部登记（测试夹具 / 进程收尾）：解铃 + 出队，返回条数。"""
    with _lock:
        ids = list(_entries)
    return sum(1 for ask_id in ids if cancel(ask_id, reason="cleared"))


# ── 本仓既有机制的接线（全部 fail-open：等待机制不得反噬收发主链路）──────────


def _activity_heartbeat(label: str):
    """心跳回调（复用 `tools.approval_human_wait.activity_heartbeat`；不可用 ⇒ no-op）。"""
    try:
        from tools.approval_human_wait import activity_heartbeat

        return activity_heartbeat(label)
    except Exception:  # pragma: no cover - 最小化环境（只有工具没有审批设施）
        return lambda: None


def _human_wait_window(session_key: Optional[str]):
    """`human_wait_window` 上下文（把这段等待从工具批次死线里排除）；不可用 ⇒ 空窗口。"""
    try:
        from tools.approval_human_wait import human_wait_window

        return human_wait_window(session_key)
    except Exception:  # pragma: no cover
        import contextlib

        return contextlib.nullcontext()


def _is_interrupted() -> bool:
    """本回合是否已被中断（`/stop`、不活动超时、委派拆除）—— 中断即结束等待。"""
    try:
        from tools.interrupt import is_interrupted

        return bool(is_interrupted())
    except Exception:  # pragma: no cover
        return False


def _drop(ask_id: str) -> None:
    with _lock:
        _entries.pop(str(ask_id), None)
