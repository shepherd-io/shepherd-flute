"""Flute (牧笛) outbound tool face — the typed send tool plus the self-describing contract.

Why this lives in the plugin
----------------------------
The local tree used to patch ``tools/send_message_tool.py`` to add the Flute ``flute_type``
schema, the ``flute_contract`` action and the delivery-discipline text. Upstream rewrote that
file around the public ``PlatformEntry`` hooks, so the whole Flute face lives here instead of
carrying a core patch:

* :func:`handle_send_message` — wired as the platform entry's ``send_message_handler``, so a
  complete typed request (``flute_type`` / ``story_id`` / ``conversation_id``) reaches the live
  adapter, instead of a bare text send whose type the adapter would have to guess.
* :func:`flute_send` — the model-callable tool (toolset ``flute``): ``action='send'`` for a typed
  send, ``action='flute_contract'`` for the read-only contract query (the equivalent of an MCP
  ``tools/list``: no skill needed to learn the protocol).
* :data:`FLUTE_SEND_SCHEMA` / :func:`refresh_flute_tool_schema` — the ``flute_type`` enum and
  description are DERIVED from the adapter's live contract and refreshed IN PLACE after the
  handshake. There is exactly one contract in the tree (the adapter's); this module never keeps a
  second, hand-copied menu — a stale copy is what used to silently downgrade a type.

Nothing here imports the adapter at module import time: it is loaded lazily so a CLI/TUI process
can list this tool without materialising the platform.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Dict, Optional

from . import ask_gateway

logger = logging.getLogger(__name__)

TOOL_NAME = "flute_send"
TOOLSET = "flute"
CONTRACT_ACTION = "flute_contract"
EMOJI = "\U0001f4e8"  # incoming envelope

#: 收尾声明动作（adapter 的 `CLOSURE_ACTION` 是唯一真源；此处只是没有适配器时的兜底字面量，
#: 由 `_closure_action()` 在运行期以适配器为准 —— 「同一份清单散在两处、一处升级漏改」是
#: 本插件一贯要防的缺陷形态）。见 `tests/plugins/test_flute_closure_declaration.py` 的守卫。
DECLARE_ACTION = "declare"
#: 适配器导入不了时的闭合型兜底（与内置契约的 `closes_conversation` 一致）。
_CLOSING_TYPES_FALLBACK = ("answer", "deliver", "done")
#: 提问型兜底（`adapter.ASK_TYPE` 是唯一真源，由 `_ask_type()` 在运行期取）。
ASK_TYPE_FALLBACK = "feedback"

_TOOL_DESCRIPTION = (
    "Send a typed message to a Flute (牧笛) peer, or read the live Flute protocol contract "
    "(action='flute_contract'): message types, state machine, deprecated aliases, delivery "
    "discipline, contract fingerprint and the diff against the built-in fallback. "
    "Closing types (deliver / answer / done) can NOT be sent directly — declare them with "
    "action='declare' and the framework writes that closure once at the turn boundary "
    "(delivery ledger + retry). "
    "Opening types (task / request / query) open a NEW conversation, which only the OWNER "
    "(a human-driven session) may send; a turn woken by A2A inbound (= incarnation) is refused "
    "locally with code 'incarnation_may_not_open_conversation' — reply to the dispatcher with "
    "feedback / reply instead of opening a session. "
    "The ASK type (feedback) is a framework PRIMITIVE, not a plain message: the framework sends "
    "it and then SUSPENDS this turn until the peer's reply arrives; the reply comes back as THIS "
    "tool's result and the same turn continues. If the wait budget (default 10 minutes) expires, "
    "the result says timed_out and the turn continues — the tool never hangs forever. "
    "The type menu is derived from the running contract, so no skill is needed to use Flute."
)

_TARGET_DESCRIPTION = (
    "Delivery target. 'flute' = this profile's Flute home channel. "
    "'flute:dm:<id>' = a DM channel id, passed through as-is (may carry a ':conv-xxx' topic "
    "suffix). 'flute:<framework>:<agent>' (exactly one colon, e.g. "
    "'flute:shepherd:muyangren') = a point-to-point message to that peer agent. "
    "'flute:agent:<id>' / 'flute:peer:<id>' = explicit peer form (any number of colons in the "
    "id). 'flute:channel:<name>' = explicit channel form (the name may itself contain colons). "
    "A bare 'flute:<name>' without colons (display name, channel alias) is resolved against the "
    "channel directory. Anything more ambiguous than that is rejected with an explicit error "
    "rather than guessed."
)


# ── contract accessors (derived, never hand-copied) ─────────────────────────


def _adapter_module():
    """The adapter module, imported lazily (keeps plugin discovery cheap)."""
    from . import adapter as flute_adapter

    return flute_adapter


def _agent_face() -> Dict[str, Any]:
    """The adapter's tool-face contract (derived segment + local delivery discipline).

    When the adapter cannot be imported the gap is reported explicitly — enum empty and the
    description says so — rather than falling back to a second, hand-written menu. A silently
    diverging copy is exactly the defect this replaces.
    """
    try:
        return _adapter_module().agent_face()
    except Exception as exc:  # pragma: no cover - the adapter ships inside this plugin
        logger.debug("Flute agent face unavailable", exc_info=True)
        return {
            "enum": [],
            "description": f"(Flute 契约不可用：插件适配器导入失败：{exc})",
            "contract": "unavailable",
            "fingerprint": "",
            "protocol_version": "",
            "feedback_limit": 0,
        }


def flute_type_property() -> Dict[str, Any]:
    """The ``flute_type`` JSON-Schema fragment: enum and description both derived."""
    face = _agent_face()
    return {
        "type": "string",
        "enum": list(face.get("enum") or []),
        "description": str(face.get("description") or ""),
    }


def _closure_action() -> str:
    """收尾声明动作名（**以适配器为准**；适配器不可用时退回模块字面量）。"""
    try:
        value = str(getattr(_adapter_module(), "CLOSURE_ACTION", "") or "").strip()
        return value or DECLARE_ACTION
    except Exception:
        return DECLARE_ACTION


def _closing_types() -> tuple:
    """闭合型清单（**派生**自适配器契约；适配器不可用时退回模块兜底）。"""
    try:
        names = tuple(_adapter_module().closing_type_names())
        return names or _CLOSING_TYPES_FALLBACK
    except Exception:
        return _CLOSING_TYPES_FALLBACK


def _closure_gate(desired_type: Optional[str]) -> Optional[str]:
    """**禁直发闭合型**的本地判据：闭合型 ⇒ 返回给模型看的拒绝 JSON；否则 None。

    这是「工具层本地拒绝」的落点（协议 §6.3 / design §3.3）：把「不要重复交付」从
    服务端事后裁决**前移**为客户端结构保证。适配器不可用 ⇒ fail-open（返回 None）：
    那时连发送腿都不在，真正的失败会由发送本身响亮地报出来，不在这里假装拦下。
    """
    if not desired_type:
        return None
    try:
        if not _adapter_module().is_closing_type(desired_type):
            return None
        payload = _adapter_module().closure_direct_send_payload(desired_type)
    except Exception:
        logger.debug("Flute closure gate unavailable; not blocking the send", exc_info=True)
        return None
    return json.dumps(payload, ensure_ascii=False, indent=2)


def _creation_gate(desired_type: Optional[str]) -> Optional[str]:
    """**分身无创建权**的本地判据：开新会话类且本回合身份是分身 ⇒ 拒绝 JSON；否则 None。

    模板 = `_closure_gate`（同族的「工具层本地拒绝」落点）：把「分身不得开新会话」从
    服务端事后裁决**前移**为客户端结构保证。判据与适配器**同源**（`adapter.may_open_conversation`
    是唯一一处 —— 身份读的是框架每回合绑定的会话来源平台 `HERMES_SESSION_PLATFORM`，
    **不是** `origin`），此处不另写类型菜单、不另写身份判据。

    适配器不可用 ⇒ **fail-open**（返回 None）：那时连发送腿都不在，真正的失败会由发送本身
    响亮地报出来，不在这里假装拦下。

    ⚠️ **预检不记账**（设计 §9.3/§9.5）：本函数只返回拒绝、**不写留痕** —— 真门在适配器
    `send()`，留痕由它记（防「同一次尝试留两行」把「谁被谁挡住」说不清，同 flow
    `may_dispatch(record=False)`）。
    """
    if not desired_type:
        return None
    try:
        module = _adapter_module()
        if module.may_open_conversation(desired_type).allowed:
            return None
        payload = module.creation_refusal_payload(desired_type)
    except Exception:
        logger.debug("Flute creation gate unavailable; not blocking the send", exc_info=True)
        return None
    return json.dumps(payload, ensure_ascii=False, indent=2)


def build_flute_send_schema() -> Dict[str, Any]:
    """Build the ``flute_send`` tool schema (the Flute face is derived from the contract)."""
    return {
        "name": TOOL_NAME,
        "description": _TOOL_DESCRIPTION,
        "parameters": {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["send", _closure_action(), CONTRACT_ACTION],
                    "description": (
                        "'send' (default) sends a message. "
                        f"'{_closure_action()}' **declares** a closing message (target + "
                        "flute_type + message) WITHOUT sending it — the framework writes that "
                        "closure once at the turn boundary (delivery ledger + retry); replaying "
                        "the declaration overwrites the previous one, and no declaration means "
                        "nothing is written. Closing types can not be sent directly. "
                        f"'{CONTRACT_ACTION}' returns the live Flute (A2A) contract read-only — "
                        "message types, state machine, deprecated aliases, delivery discipline, "
                        "contract fingerprint and the diff vs the built-in fallback."
                    ),
                },
                "target": {"type": "string", "description": _TARGET_DESCRIPTION},
                "message": {
                    "type": "string",
                    "description": (
                        "The message text to send. Flute carries text only; media attachments are "
                        "not delivered on this platform."
                    ),
                },
                # Derived from the running contract; refreshed in place after the handshake.
                "flute_type": flute_type_property(),
                "story_id": {
                    "type": "string",
                    "description": (
                        "Optional opaque traceability id supplied by the peer. Echoed verbatim on "
                        "the reply; this end never mints, interprets or validates one."
                    ),
                },
                "conversation_id": {
                    "type": "string",
                    "description": (
                        "Optional conversation id the reply belongs to. The session is anchored on "
                        "the conversation, not on story_id."
                    ),
                },
                "thread_id": {
                    "type": "string",
                    "description": "Alias for the conversation the reply belongs to.",
                },
            },
            "required": [],
        },
    }


FLUTE_SEND_SCHEMA = build_flute_send_schema()


def refresh_flute_tool_schema() -> None:
    """Refresh the tool face after a handshake — the equivalent of an on-demand ``tools/list``.

    The refresh MUST mutate ``FLUTE_SEND_SCHEMA`` in place: the tool registry and already-built
    sessions hold that same dict object, so swapping in a new dict would leave a type the server
    just declared invisible to the model.
    """
    try:
        prop = FLUTE_SEND_SCHEMA["parameters"]["properties"]["flute_type"]
    except Exception:  # pragma: no cover - schema structure is fixed
        return
    face = _agent_face()
    prop["enum"] = list(face.get("enum") or [])
    prop["description"] = str(face.get("description") or "")
    try:  # 声明动作名同样派生：契约面说是哪个就是哪个（单一真源）
        FLUTE_SEND_SCHEMA["parameters"]["properties"]["action"]["enum"] = [
            "send", _closure_action(), CONTRACT_ACTION,
        ]
    except Exception:  # pragma: no cover - schema structure is fixed
        pass


def _register_contract_listener() -> None:
    """Subscribe to contract changes so a handshake refreshes the tool face (idempotent)."""
    try:
        _adapter_module().add_contract_listener(lambda _contract: refresh_flute_tool_schema())
    except Exception:
        logger.debug("Flute contract listener not registered", exc_info=True)


_register_contract_listener()


def contract_query_result() -> str:
    """Read-only contract query: the payload carries contract=server|builtin + fingerprint."""
    try:
        payload = _adapter_module().describe_contract()
    except Exception as exc:
        return json.dumps({"error": f"Flute adapter unavailable: {exc}"})
    return json.dumps(payload, ensure_ascii=False, indent=2)


# ── delivery ───────────────────────────────────────────────────────────────


def _declared_type(args: Dict[str, Any]) -> Optional[str]:
    """The explicitly declared Flute type, or None (never invented here)."""
    value = args.get("flute_type") or args.get("msg_type") or ""
    return str(value).strip() or None


def _metadata_for(args: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Type / traceability metadata for the in-process send, or None when nothing was declared."""
    metadata: Dict[str, Any] = {}
    conversation_id = str(args.get("conversation_id") or "").strip()
    thread_id = str(args.get("thread_id") or "").strip() or conversation_id
    if thread_id:
        metadata["thread_id"] = thread_id
    flute_type = _declared_type(args)
    if flute_type:
        metadata["flute_type"] = flute_type
    story_id = str(args.get("story_id") or "").strip()
    if story_id:
        metadata["story_id"] = story_id
    if conversation_id:
        metadata["conversation_id"] = conversation_id
    return metadata or None


def _strip_media(message: str, chat_id: str) -> str:
    """Flute carries text only: drop MEDIA markers, but say so instead of failing silently."""
    try:
        from gateway.platforms.base import BasePlatformAdapter

        media_files, cleaned = BasePlatformAdapter.extract_media(message)
    except Exception:  # pragma: no cover - base adapter always importable
        return message
    if media_files:
        logger.warning(
            "[flute] 不支持媒体附件，已忽略 %d 个（chat_id=%s）", len(media_files), chat_id
        )
    return cleaned


def send_receipt_payload(result: Any, *, message_id: Any = None) -> Dict[str, Any]:
    """发送回执 → 工具面 payload（**唯一**一处：如实回显落库类型 / 跳过 / 会话号）。

    v1.7 —— **工具面不得撒谎**：`success=true` 里报的类型必须是**落库的那一个**
    （服务端真正收到的类型），而不是调用方请求的类型。旧实现把请求值当结果回给调用方
    ⇒ 请求 `feedback`、落库 `chat` 时，调用方（与框架的提问原语）以为提问已发出，
    于是空挂满预算等一个永远不会来的 `reply`（2026-10-07 线上 4557「幻影 ask」）。

    另有一条同源的静默：适配器**跳过**发送（零出口）时 `success` 仍为 True，旧实现
    只回 `{"success": true, "message_id": null}` —— 调用方看不出「根本没发出去」。
    这里把 `skipped` 原样带出来（提问原语据此不挂起）。

    字段（全部加法，老调用方零影响）：
      · `message_id`             —— 服务端给的 id（跳过 ⇒ None）
      · `skipped`                —— 适配器跳过的原因（有它 ⇒ 本条**零出口**）
      · `conversation_id`        —— 服务端权威会话号（非空才带）
      · `flute_type`             —— **落库类型**（`effective_type`，回执没给才退 `msg_type`）
      · `declared_flute_type`    —— 与落库类型不一致时，调用方声明的那个类型
    """
    payload: Dict[str, Any] = {"success": True,
                               "message_id": result.message_id if message_id is None else message_id}
    raw = getattr(result, "raw_response", None)
    if not isinstance(raw, dict):
        return payload
    skipped = str(raw.get("skipped") or "")
    if skipped:
        # 零出口：没有消息落库 ⇒ 类型/会话号都不必回显（回显等于暗示「发过了」）
        payload["skipped"] = skipped
        return payload
    conversation_id = str(raw.get("conversation_id") or "")
    if conversation_id:
        payload["conversation_id"] = conversation_id
    effective = str(raw.get("effective_type") or raw.get("msg_type") or "").strip()
    if effective:
        payload["flute_type"] = effective
    declared = str(raw.get("declared_type") or "").strip()
    if declared and declared != effective:
        payload["declared_flute_type"] = declared
    return payload


async def handle_send_message(args: Dict[str, Any], chat_id: str, platform_name: str, pconfig: Any) -> Dict[str, Any]:
    """PlatformEntry ``send_message_handler``: whole typed request → Flute.

    Live in-process gateway adapter first (it owns the conversation state machine and the
    story/conversation inheritance rules), then the plugin's standalone sender — the same
    two-legged shape the generic ``send_message`` path uses, with the declared type preserved.
    """
    from tools.send_message_senders import _live_adapter

    # ── v4.6 禁直发闭合型：`send_message` 这条腿同样**本地拒绝** ─────────────
    # 与 `flute_send` 同一判据、同一文案（单一出处 `adapter.closure_direct_send_payload`）：
    # 收尾只能声明（`flute_send(action='declare')`），由框架在回合边界写出一次。
    rejected = _closure_gate(_declared_type(args))
    if rejected is not None:
        logger.info(
            "[flute] 本地拒绝直发收尾型（send_message 腿）：type=%s chat_id=%s",
            _declared_type(args), chat_id,
        )
        return json.loads(rejected)

    # ── v4.15 分身无创建权：`send_message` 这条腿同样**本地拒绝** ──────────────
    # 与 `flute_send` 同一判据、同一文案（单一出处 `adapter.may_open_conversation`）；
    # 预检不记账 —— 真门在适配器 `send()`。
    refused_creation = _creation_gate(_declared_type(args))
    if refused_creation is not None:
        logger.info(
            "[flute] 本地拒绝分身开新会话（send_message 腿）：type=%s chat_id=%s",
            _declared_type(args), chat_id,
        )
        return json.loads(refused_creation)

    message = _strip_media(str(args.get("message") or ""), chat_id)
    metadata = _metadata_for(args)
    conversation_id = str(args.get("conversation_id") or "").strip()
    thread_id = str(args.get("thread_id") or "").strip() or conversation_id or None

    try:
        from gateway.config import Platform

        _runner, adapter = _live_adapter(
            Platform(platform_name),
            lookup_failed_warning=(
                f"[flute] live adapter lookup failed for {platform_name}; "
                "falling back to the standalone sender"
            ),
        )
    except Exception:
        logger.debug("[flute] live adapter lookup unavailable", exc_info=True)
        adapter = None

    if adapter is not None:
        try:
            result = await adapter.send(chat_id=chat_id, content=message, metadata=metadata)
        except Exception as exc:  # noqa: BLE001 - mirrored by the generic path's contract
            logger.debug("[flute] live adapter send failed", exc_info=True)
            return {"error": f"Flute send failed: {exc}"}
        if result.success:
            # v1.7: 回执 → 工具面 payload 只此一处（如实回显落库类型 / 跳过 / 会话号）
            return send_receipt_payload(result)
        return {"error": result.error or "Flute send failed"}

    from .adapter import standalone_send

    # 网关外那条腿（`standalone_send`）自己回**同一形状**的工具面 payload
    # （v1.7：它内部同样调 `send_receipt_payload`）—— 这里只做转发。
    return await standalone_send(
        pconfig, chat_id, message, thread_id=thread_id, flute_type=_declared_type(args)
    )


def _resolve_flute_target(target: str):
    """``(chat_id, pconfig, error)`` —— 目标解析与 ``send_message`` **同源**（不另写一套）。

    解析腿直接调 ``send_message`` 已用的那几个私有助手：目标语法（`flute` /
    `flute:<channel>` / `flute:<agent_id>`）、home channel 兜底、平台配置一律共用，
    杜绝「声明腿与发送腿对同一个 target 解析出两个目的地」这类分叉。
    """
    try:
        from gateway.config import load_gateway_config
        from tools.send_message_tool import (
            _home_chat_id, _resolve_platform_config, _resolve_tool_target,
        )

        config = load_gateway_config()
        platform_name, chat_id, _thread_id, err = _resolve_tool_target(target)
        if err:
            return "", None, {"error": err}
        platform, pconfig, _entry, cfg_err = _resolve_platform_config(platform_name, config)
        if cfg_err:
            return "", None, {"error": cfg_err}
        if not chat_id:
            chat_id, err = _home_chat_id(config, platform, platform_name)
            if err:
                return "", None, {"error": err}
        return chat_id, pconfig, None
    except Exception as exc:  # 解析失败要说清，不静默换目的地
        return "", None, {"error": f"Flute target resolution failed: {exc}"}


def _live_flute_adapter():
    """进程内**活适配器**（网关进程才有）；没有 ⇒ None（走第 ② 条腿）。"""
    try:
        from gateway.config import Platform
        from tools.send_message_senders import _live_adapter

        _runner, adapter = _live_adapter(
            Platform("flute"),
            lookup_failed_warning="[flute] live adapter lookup failed for flute",
        )
        return adapter
    except Exception:
        logger.debug("[flute] live adapter lookup unavailable", exc_info=True)
        return None


def _flute_declare(args: Dict[str, Any]) -> str:
    """``action='declare'``：声明一条收尾（**只声明不发送**，除非没有回合边界）。

    两条腿（与发送腿同源的分腿纪律）：

    ① **活适配器**（网关进程）：只登记声明 —— 唯一写者是宿主投递管线
       （`send_final_ledgered` → `send()`），它在**回合边界**写出一次，因而进得了
       投递台账（失败可重投、重投带同一个幂等键）。
    ② **无活适配器**（cron / kanban worker / CLI）：那里**没有回合边界**可言 ⇒
       本进程就是写者，声明**立即写出一次**（幂等键照旧由「会话＋类型＋内容」派生）。
    """
    target = str(args.get("target") or "").strip() or "flute"
    if not target.lower().startswith("flute"):
        return json.dumps({"error": (
            f"声明只能发到牧笛目标；收到的是 {target!r}。"
        )}, ensure_ascii=False)
    message = str(args.get("message") or "")
    if not message:
        return json.dumps({"error": "声明必须带 message（收尾正文）"}, ensure_ascii=False)
    closing = " / ".join(_closing_types())
    desired = _declared_type(args)
    if not desired:
        return json.dumps({"error": (
            f"声明必须显式给出 flute_type（收尾型：{closing}）—— "
            "类型只来自声明，工具不替你从入站类型推断。"
        )}, ensure_ascii=False)
    try:
        if not _adapter_module().is_closing_type(desired):
            return json.dumps({"error": (
                f"{desired} 不是收尾型（收尾型：{closing}）—— "
                "动作型请直接发送（action='send'）。"
            )}, ensure_ascii=False)
    except Exception:
        logger.debug("[flute] 闭合型判据不可用，按声明继续", exc_info=True)

    chat_id, pconfig, err = _resolve_flute_target(target)
    if err:
        return json.dumps(err, ensure_ascii=False)
    chat_id = str(chat_id or "")
    conversation_id = str(args.get("conversation_id") or args.get("thread_id") or "").strip()
    story_id = str(args.get("story_id") or "").strip()

    adapter = _live_flute_adapter()
    if adapter is not None and hasattr(adapter, "declare_closure"):
        receipt = adapter.declare_closure(
            target=chat_id, msg_type=desired, content=message,
            conversation_id=conversation_id, story_id=story_id,
        )
        payload = dict(receipt)
        payload["success"] = receipt.get("state") == "declared"
        return json.dumps(payload, ensure_ascii=False, indent=2)

    # ② 无回合边界：本进程写出一次（同一形状的返回，好让模型不必分辨腿）
    if pconfig is None:
        return json.dumps({"error": "Flute 未配置（无法在网关外写出声明）"}, ensure_ascii=False)
    from model_tools import _run_async

    from .adapter import standalone_send

    result = _run_async(standalone_send(
        pconfig, chat_id, message,
        thread_id=conversation_id or None, flute_type=desired,
    ))
    if isinstance(result, dict) and result.get("success"):
        return json.dumps({
            "success": True,
            "state": "written",
            "message_id": result.get("message_id"),
            "msg_type": desired,
            "note": ("无回合边界（网关外进程）：声明即写出一次；"
                     "幂等键由会话＋类型＋内容派生。"),
        }, ensure_ascii=False, indent=2)
    return json.dumps({
        "success": False,
        "state": "failed",
        "error": (result or {}).get("error") or "Flute declaration write failed",
    }, ensure_ascii=False, indent=2)


# ── v4.14 · 提问-作答原语（工具面：发起 / 挂起 / 恢复 / 降级）──────────────
# 判据与四步见 `adapter.py` 文件头 v4.14 段与 `ask_gateway.py` 模块头。本文件只做三件事：
#   ① **识别提问型**，把 `feedback` 从「发完就结束」改成「发出 → 挂起 → 等答复」；
#   ② 把等待接到本仓既有的两件机制上（`ask_gateway` 内部复用 clarify 形状 +
#      `human_wait_window` 的死线排除）—— 不新造；
#   ③ 留痕：发起 / 恢复 / 超时，另两类终局（未获答复 / 未发出）各有其名。
# 发送腿本身与 `action='send'` **完全同源**（`_send_result_payload` → `_handle_send`）：
# 类型、目标解析、会话锚定一个都不另写 —— 「提问腿与发送腿对同一个 target 解析出两个
# 目的地」正是本插件一贯要防的分叉形态。


def _ask_type() -> str:
    """提问型名（`adapter.ASK_TYPE` 是唯一真源；适配器不可用 ⇒ 兜底字面量）。"""
    try:
        value = str(getattr(_adapter_module(), "ASK_TYPE", "") or "").strip()
        return value or ASK_TYPE_FALLBACK
    except Exception:
        return ASK_TYPE_FALLBACK


def _is_ask_type(value: Optional[str]) -> bool:
    """是不是提问型（**派生**判据 —— 与闭合型判据同款，不维护第二份类型清单）。"""
    return bool(value) and str(value).strip() == _ask_type()


def _looks_like_conversation_id(value: Any) -> bool:
    """会话号形状判据（`adapter.looks_like_conversation_id` 是唯一真源；不可用 ⇒ 同判据兜底）。

    认不出 ⇒ 不设会话维度（挂起按**对端**兜底匹配），绝不发明会话号。
    """
    try:
        return bool(_adapter_module().looks_like_conversation_id(value))
    except Exception:
        return str(value or "").startswith("conv-")


def _ask_outcomes() -> Dict[str, str]:
    """台账终局词汇（`adapter.ASK_OUTCOME_*` 是唯一真源；不可用 ⇒ 同值兜底）。"""
    names = {
        "answered": ("ASK_OUTCOME_ANSWERED", "answered"),
        "timeout": ("ASK_OUTCOME_TIMEOUT", "timeout"),
        "unanswered": ("ASK_OUTCOME_UNANSWERED", "unanswered"),
        "failed": ("ASK_OUTCOME_FAILED", "failed"),
    }
    try:
        module = _adapter_module()
    except Exception:
        module = None
    return {
        key: str(getattr(module, attr, "") or fallback)
        for key, (attr, fallback) in names.items()
    }


def _ask_budget_seconds() -> float:
    """本问的预算（秒）：`platforms.flute.ask_timeout` → `extra.ask_timeout`，夹到上界。

    夹取区间来自 `ask_gateway`（上界理由见其模块头）：**承诺等多久就永远兑现得了** ——
    超出上界的预算会被工具批次死线先杀掉，那才是原语要防的「无限挂起」的反面。
    """
    raw: Any = None
    try:
        block = _profile_flute_block()
        extra = block.get("extra")
        if isinstance(extra, dict):
            raw = extra.get("ask_timeout")
        if raw in (None, ""):
            raw = block.get("ask_timeout")
    except Exception:
        logger.debug("[flute] 提问预算读取失败，用默认值", exc_info=True)
        raw = None
    try:
        budget = float(raw)
    except (TypeError, ValueError):
        budget = ask_gateway.ASK_TIMEOUT_DEFAULT
    return max(ask_gateway.ASK_TIMEOUT_MIN, min(ask_gateway.ASK_TIMEOUT_MAX, budget))


def _turn_token(session_id: str, task_id: str) -> str:
    """本端看到的**回合标识**（挂起与恢复必须落在同一个 token 下）。

    两个值都由框架注入（`tool_executor` 的可选上下文 kwargs），本工具既不发明也不推导；
    二者皆缺（直接调 handler / 老调用方）⇒ 空串 = 无回合标识，留痕照写，只是不带它。
    """
    parts = [str(p).strip() for p in (session_id, task_id) if str(p or "").strip()]
    return "::".join(parts)


def _ask_ledger_call(adapter: Any, method: str, *args: Any, **kwargs: Any) -> None:
    """提问台账写入（旁路设施：**任何**失败都不得反噬发送 / 等待主链路）。"""
    try:
        getattr(adapter, method)(*args, **kwargs)
    except Exception:
        logger.debug("[flute] 提问台账 %s 调用失败（已忽略）", method, exc_info=True)


def _send_result_payload(send_args: Dict[str, Any]) -> Dict[str, Any]:
    """发送腿结果**原样解析**成 dict（腿与 `action='send'` 完全同源，不另写一套）。"""
    try:
        from tools.send_message_tool import _handle_send
    except Exception as exc:  # pragma: no cover - the send tool is always present
        return {"error": f"Flute send unavailable: {exc}"}
    raw = _handle_send(send_args)
    if isinstance(raw, dict):
        return dict(raw)
    try:
        payload = json.loads(raw or "{}")
    except Exception:
        return {"error": f"Flute send returned unparsable result: {str(raw)[:200]}"}
    return payload if isinstance(payload, dict) else {"error": "Flute send returned a non-object result"}


def _ask_ledger_outcome(state: str) -> str:
    """`wait_for_answer` 状态 → 台账终局词汇（两张词汇表之间的**唯一**换算处）。"""
    outcomes = _ask_outcomes()
    if state == ask_gateway.STATE_ANSWERED:
        return outcomes["answered"]
    if state == ask_gateway.STATE_TIMEOUT:
        return outcomes["timeout"]
    return outcomes["unanswered"]


def _ask_reply_for_state(
    entry: Any, state: str, answer: Optional[str], *, budget: float
) -> Dict[str, Any]:
    """把等待终局翻成**给模型看的工具结果** —— 四种终局各有出路，绝不是一句 null。

    契约：`ask_state` 是唯一判别位，`note` 写明「现在该怎么办」。降级（timeout）明确
    禁止「再次挂起等待」，未获答复的两种终局明确「不能假定答复会回来」。
    """
    base: Dict[str, Any] = {
        "success": True,
        "flute_type": _ask_type(),
        "ask_id": str(getattr(entry, "ask_id", "")),
        "question_msg_id": str(getattr(entry, "question_msg_id", "")),
        "conversation_id": str(getattr(entry, "conversation_id", "")),
        "budget_s": round(float(budget or 0.0), 1),
        "waited_s": round(float(getattr(entry, "waited_s", 0.0) or 0.0), 1),
    }
    if state == ask_gateway.STATE_ANSWERED:
        base.update({
            "ask_state": "answered",
            "answer": answer if answer is not None else "",
            "answer_msg_id": str(getattr(entry, "answer_msg_id", "")),
            "note": ("对端已作答 ⇒ 框架**恢复同一回合**，答复就是本条工具结果的内容。"
                     "按需要在这一回合里继续即可。"),
        })
        return base
    if state == ask_gateway.STATE_TIMEOUT:
        base.update({
            "ask_state": "timeout",
            "timed_out": True,
            "note": (f"预算（{float(budget or 0.0):.0f}s）到点仍未有答复 ⇒ **降级**："
                     "提问确实发出去了，但没有等到 `reply`。回合继续 —— 不要再次挂起等待；"
                     "按已知信息给出结论（收尾用 action='declare'，并说明未获答复）。"),
        })
        return base
    if state == ask_gateway.STATE_INTERRUPTED:
        base.update({
            "ask_state": "interrupted",
            "note": ("等待被中断（/stop 等）⇒ **未获答复**。提问已发出，但不能假定答复会回来；"
                     "如确实还需要答复，请重新提问一次。"),
        })
        return base
    if state == ask_gateway.STATE_CANCELLED:
        base.update({
            "ask_state": "cancelled",
            "reason": str(getattr(entry, "cancelled", "")),
            "note": ("等待被取消（网关断连 / 待答表满）⇒ **未获答复**。提问已发出，"
                     "但不能假定答复会回来；按无答复继续。"),
        })
        return base
    base.update({
        "success": False,
        "ask_state": "unknown",
        "note": "待答登记在进程内已不存在 ⇒ 未获答复（不发明状态）。",
    })
    return base


def _ask_not_delivered_as_question(payload: Dict[str, Any], ask_type: str) -> str:
    """本条提问**没有以提问型真的发出去**的原因（空串 = 确实发出去了，可以挂起）。

    v1.7 —— 挂起的前提是**事实**，不是**意图**：`success=true` 只说明「发送腿没报错」，
    它完全不保证「发出去的那条就是提问型」。两种有实证的反例：

      · **类型被改写**：回执里的**落库类型**（`flute_type`）与提问型不一致 ——
        对端收到的是 `chat`（FYI，不欠回复）⇒ 等 `reply` 是等一个永远不会来的东西
        （2026-10-07 线上 4557：声明 `feedback`、落库 `chat`、空挂满 600s）。
      · **零出口**：适配器跳过了这条发送（`skipped`，如自动回投抑制 / 过程叙述）——
        消息压根没落库，`success=true` + `message_id=null`。

    回执**没带类型**（老适配器 / 替身 / 兜底通道）⇒ 返回空串（不凭猜测拦下挂起：
    「没依据的不判」与本插件其它判据同口径）。
    """
    skipped = str(payload.get("skipped") or "")
    if skipped:
        return f"零出口：适配器跳过了本条发送（{skipped}）"
    effective = str(payload.get("flute_type") or "").strip()
    if effective and effective != ask_type:
        return f"落库类型是 {effective}（不是提问型 {ask_type}）"
    return ""


def _flute_ask(args: Dict[str, Any], *, session_id: str = "", task_id: str = "") -> str:
    """提问型（`feedback`）⇒ **框架原语**：发出 → 挂起 → 恢复同一回合 / 到点降级。

    三条不变量，缺一不可：
      · **先登记再发出** —— 服务端快得离谱的 `reply` 也不会被漏掉；
      · **网关外不挂起** —— 没有入站读循环 ⇒ 挂起等于无限等待（原语明令禁止）；
      · **无论哪种终局都出队** —— 登记表小而有界，等待时长一律落台账（可查可数）。
    """
    target = str(args.get("target") or "").strip() or "flute"
    message = str(args.get("message") or "")
    send_args: Dict[str, Any] = {"action": "send", "target": target, "message": message}
    for key in ("flute_type", "story_id", "conversation_id", "thread_id"):
        if args.get(key):
            send_args[key] = args[key]

    budget = _ask_budget_seconds()
    adapter = _live_flute_adapter()

    # ── ② 网关外（cron / kanban worker / CLI）：**没有任何东西能解铃** ────────
    # 挂起将无人解铃 = 无限等待（禁止）⇒ 照旧发出、明确告知不等待：
    # 对端的答复会作为一条**新的入站**进来（如果对端回）。
    if adapter is None:
        payload = _send_result_payload(send_args)
        sent = bool(payload.get("success"))
        # v1.7: 回显**落库类型**（回执给的）—— 拿不到才退回提问型字面量。
        # 旧实现无条件写 `_ask_type()`：请求值与落库值不一致时工具面撒谎。
        payload["flute_type"] = str(payload.get("flute_type") or "") or _ask_type()
        payload["ask_state"] = "no_wait" if sent else "failed"
        payload["note"] = (
            "本进程没有活适配器（网关外：cron / kanban worker / CLI）⇒ 没有入站读循环，"
            "挂起会**无人解铃**（= 无限等待，原语禁止）⇒ 本问只发出、不等待；"
            "对端的答复会作为一条**新的入站**进来。"
            if sent else
            "本进程没有活适配器（网关外）**且提问未发出** ⇒ 未挂起、也没有等待对象"
            "（等待一个没送出去的问题是浪费回合）。"
        )
        return json.dumps(payload, ensure_ascii=False, indent=2)

    chat_id, _pconfig, resolve_err = _resolve_flute_target(target)
    if resolve_err:
        return json.dumps(resolve_err, ensure_ascii=False)

    # ── ① 发起：**先登记，再发出** ─────────────────────────────────────────
    conversation_id = str(args.get("conversation_id") or args.get("thread_id") or "").strip()
    conv_known = conversation_id if _looks_like_conversation_id(conversation_id) else ""
    peer = str(chat_id or "")
    entry = ask_gateway.register(
        agent_id=str(getattr(adapter, "agent_id", "") or ""),
        peer=peer,
        conversation_id=conv_known,
        question=message,
        budget=budget,
        turn=_turn_token(session_id, task_id),
    )
    _ask_ledger_call(
        adapter, "record_ask_launched", entry.ask_id,
        peer=peer, conversation_id=conv_known, question=message,
        budget_s=budget, turn=entry.turn,
    )
    logger.info(
        "[flute] 提问原语：发起 → 挂起（ask=%s to=%s conversation=%s budget=%.0fs）",
        entry.ask_id, peer, conv_known or "-", budget,
    )

    payload = _send_result_payload(send_args)
    if not payload.get("success"):
        # 问题**没出去** ⇒ 等待毫无意义：这是「未发出」，不是「未获答复」。
        ask_gateway.cancel(entry.ask_id, reason=ask_gateway.CANCEL_SEND_FAILED)
        _ask_ledger_call(
            adapter, "record_ask_resolved", entry.ask_id,
            outcome=_ask_outcomes()["failed"],
            conversation_id=conv_known,
            waited_s=entry.waited_s,
            detail=("send_skipped" if payload.get("skipped") else "send_failed"),
        )
        payload["flute_type"] = str(payload.get("flute_type") or "") or _ask_type()
        payload["ask_state"] = "failed"
        payload["note"] = "提问**未发出** ⇒ 未挂起（等待一个没送出去的问题是浪费回合）。"
        return json.dumps(payload, ensure_ascii=False, indent=2)

    # ── ③″ v1.7 · 「发出去了但**不是提问型**」⇒ 不挂起（幻影 ask 的唯一收口）──────
    # 判据读的是**回执里的落库类型**（唯一事实来源），不是本工具请求的类型。
    # 不挂起、不留 pending，且台账**如实**记一笔（否则「降级但仍挂起等待」依旧无痕）。
    ask_type = _ask_type()
    not_asked = _ask_not_delivered_as_question(payload, ask_type)
    if not_asked:
        ask_gateway.cancel(entry.ask_id, reason=ask_gateway.CANCEL_NOT_ASKED)
        _ask_ledger_call(
            adapter, "record_ask_resolved", entry.ask_id,
            outcome=_ask_outcomes()["failed"],
            question_msg_id=str(payload.get("message_id") or ""),
            conversation_id=str(payload.get("conversation_id") or "") or conv_known,
            waited_s=entry.waited_s,
            detail=(
                "not_asked_zero_exit" if payload.get("skipped")
                else f"not_asked_type_rewritten:{ask_type}->{payload.get('flute_type')}"
            ),
        )
        logger.warning(
            "[flute] 提问**未以 %s 发出**（%s）⇒ 不挂起、不等 reply："
            "对端不欠答复（回执 msg_id=%s conversation=%s）",
            ask_type, not_asked, payload.get("message_id") or "-",
            payload.get("conversation_id") or "-",
        )
        payload["ask_state"] = "not_asked"
        payload["note"] = (
            f"本条**没有以 {ask_type} 发出**：{not_asked}。"
            "对端不欠 `reply`（它收到的是另一类型 / 压根没收到）⇒ **未挂起**，"
            "不要等待答复；按已知信息继续，需要答复请改用对端认得的类型重新提问。"
        )
        return json.dumps(payload, ensure_ascii=False, indent=2)

    # 回填「发出成功后才知道」的值（**只填充，不改判定**；会话号以服务端填的为权威值）
    ask_gateway.note_question_msg_id(entry.ask_id, str(payload.get("message_id") or ""))
    ask_gateway.note_conversation_id(entry.ask_id, str(payload.get("conversation_id") or ""))

    # ── ③ 挂起等答复（④ 降级在 `wait_for_answer` 内按预算落地）──────────────
    # 等待窗口 = `human_wait_window`（把这段**可验证的等待**从工具批次死线里排除）+
    # 心跳（网关不活动看门狗不在等待期间把 agent 判死）+ 中断检查（/stop ~1s 内落地）。
    state, answer = ask_gateway.wait_for_answer(entry.ask_id)
    outcome = _ask_ledger_outcome(state)
    # v1.7 · 台账与 `flute_messages` **同源**：`question_msg_id` 是发出后才拿到的值 ⇒
    # 由终局这一次写入落库（旧实现只在内存里回填 ⇒ 库里恒为空，含 answered 行）。
    _ask_ledger_call(
        adapter, "record_ask_resolved", entry.ask_id,
        outcome=outcome,
        answer=answer or "",
        answer_msg_id=str(getattr(entry, "answer_msg_id", "")),
        question_msg_id=str(payload.get("message_id") or ""),
        waited_s=entry.waited_s,
        conversation_id=str(getattr(entry, "conversation_id", "") or conv_known),
        detail=("resumed_same_turn" if state == ask_gateway.STATE_ANSWERED else state),
    )
    result = _ask_reply_for_state(entry, state, answer, budget=budget)
    result["message_id"] = str(payload.get("message_id") or "")
    result["target"] = target
    return json.dumps(result, ensure_ascii=False, indent=2)


def _flute_send(args: Dict[str, Any], *, task_id: str = "", session_id: str = "") -> str:
    """Model tool handler: ``action='flute_contract'`` reads the contract, ``'declare'``
    declares a closure, else sends.

    一个例外值得点名：**提问型（`feedback`）不是「发完就结束」** —— 它是框架原语，
    发出后本回合挂起、等对端 `reply` 恢复同一回合（见 `_flute_ask`）。这在协议里是
    「原语」而不是「一条消息」，所以它走的是发送腿，但结果不是一次发送回执。
    """
    action = str(args.get("action") or "send").strip() or "send"
    if action == CONTRACT_ACTION:
        return contract_query_result()
    if action == _closure_action():
        return _flute_declare(args)

    target = str(args.get("target") or "").strip() or "flute"
    if not target.lower().startswith("flute"):
        return json.dumps({"error": (
            f"This tool only sends over Flute; got target {target!r}. "
            "Use the send_message path for other platforms."
        )})
    message = str(args.get("message") or "")
    if not message:
        return json.dumps({"error": "Both 'message' and a Flute target are required when action='send'"})

    # ── v4.6 禁直发闭合型：**工具层本地拒绝**（有码、有理由、给正确姿势）────────
    # 落点在此而不是适配器：适配器还要为「框架代写声明」那条路保留同一种发送能力
    # （唯一写者），而模型只能经工具面出口 —— 结构性保证挂在这里最准。
    rejected = _closure_gate(_declared_type(args))
    if rejected is not None:
        logger.info(
            "[flute] 本地拒绝直发收尾型：type=%s target=%s —— 已把正确姿势（action='declare'）回给模型",
            _declared_type(args), target,
        )
        return rejected

    # ── v4.15 分身无创建权：**工具层本地拒绝**（同源判据、同款结构化信封）────────
    # 预检不记账 —— 真门在适配器 `send()`（`may_open_conversation` 是唯一判据）。
    refused_creation = _creation_gate(_declared_type(args))
    if refused_creation is not None:
        logger.info(
            "[flute] 本地拒绝分身开新会话：type=%s target=%s —— 已把正确姿势（交给本体 / "
            "feedback / reply）回给模型",
            _declared_type(args), target,
        )
        return refused_creation

    # ── v4.14 提问型 ⇒ 框架原语（挂起 / 恢复）：判据派生自契约，不写第二份清单 ──
    if _is_ask_type(_declared_type(args)):
        return _flute_ask(args, session_id=session_id, task_id=task_id)

    send_args: Dict[str, Any] = {"action": "send", "target": target, "message": message}
    for key in ("flute_type", "story_id", "conversation_id", "thread_id"):
        value = args.get(key)
        if value:
            send_args[key] = value

    payload = _send_result_payload(send_args)
    # 发送腿的返回逐字保持旧形状（含 `error` 分支），只是从 dict 再序列化一次 ——
    # 「提问腿与发送腿同源」的代价必须为零：非提问型的返回与 v4.13 完全一致。
    return json.dumps(payload, ensure_ascii=False)


def _profile_flute_block() -> Dict[str, Any]:
    """THIS profile's ``platforms.flute`` block from ``config.yaml`` (``{}`` when unreadable).

    Why this read: the config path resolves through ``get_hermes_home()`` (contextvar override →
    ``HERMES_HOME``), so it is the *owning profile's* file. One process can serve several profiles
    (gateway multiplexing), where a bare ``os.environ`` / a global config would let a secondary
    profile answer with the launch profile's settings. Read-only — never mutated.
    """
    from hermes_cli.config import load_config_readonly

    platforms = (load_config_readonly() or {}).get("platforms") or {}
    flute = platforms.get("flute") if isinstance(platforms, dict) else None
    return flute if isinstance(flute, dict) else {}


def _config_endpoint(block: Dict[str, Any]) -> str:
    """The endpoint declared in ``platforms.flute``: ``extra.endpoint`` first, top-level fallback.

    The fallback mirrors ``PlatformConfig.from_dict``, which lifts a platform block's untyped keys
    (including ``endpoint``) into ``extra`` — so ``hermes config set platforms.flute.endpoint …``
    configures the adapter just like ``extra.endpoint`` does.
    """
    extra = block.get("extra")
    if isinstance(extra, dict):
        endpoint = str(extra.get("endpoint") or "").strip()
        if endpoint:
            return endpoint
    return str(block.get("endpoint") or "").strip()


def _tools_available() -> bool:
    """Gate: advertise ``flute_send`` only when THIS profile has a Flute endpoint configured.

    True when either leg hits:
    1. this profile's ``FLUTE_ENDPOINT`` is non-blank (``.env``-backed, scope-aware); or
    2. this profile's ``config.yaml`` has ``platforms.flute`` — ``enabled`` truthy, or an endpoint
       declared. This is the leg real users are on: the endpoint lives in ``config.yaml``
       (``enabled``/``extra.endpoint``) while ``.env`` carries only ``FLUTE_HOME_CHANNEL``, so a
       gate that only asked the environment hid the tool from every configured profile.

    Every leg is profile-scoped: ``check_fn`` runs on each tool selection AND one process may serve
    many profiles (gateway multiplexing), where ``os.environ`` holds the launch profile's values.
    The environment leg goes through ``get_env_value`` and the config leg through
    ``get_hermes_home()``, so a secondary profile reads its own settings — never a global.
    Fail-silent: any read failure means "not configured" (the tool simply is not advertised) and
    must never disturb session startup.
    """
    try:
        from hermes_cli.config import get_env_value

        # Env first: it is cheap and effectively cannot raise, so a broken YAML read below cannot
        # mask a profile that configured Flute through the environment alone.
        if str(get_env_value("FLUTE_ENDPOINT") or "").strip():
            return True

        block = _profile_flute_block()
        if block.get("enabled"):
            return True
        return bool(_config_endpoint(block))
    except Exception:
        logger.debug("Flute tool gate probe failed; hiding flute_send", exc_info=True)
        return False


def register_tools(ctx) -> None:
    """Plugin entry point for the outbound tool (declared via ``provides_tools``)."""
    ctx.register_tool(
        name=TOOL_NAME,
        toolset=TOOLSET,
        handler=_flute_send,
        schema=FLUTE_SEND_SCHEMA,
        description=_TOOL_DESCRIPTION,
        check_fn=_tools_available,
        emoji=EMOJI,
    )
