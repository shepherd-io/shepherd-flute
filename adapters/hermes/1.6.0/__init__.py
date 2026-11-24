"""Flute Post (牧笛) platform plugin: registers the inbound ``flute`` platform adapter and the
standalone sender through the public ``PluginContext``."""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

__all__ = ["register"]

# Injected into the system prompt for sessions whose destination is this platform. It carries the
# delivery discipline (see A2A_DELIVERY_DISCIPLINE in adapter.py) in the form the model sees.
_PLATFORM_HINT = (
    "You are reachable over Flute (牧笛), a local agent-to-agent bus, and your replies go to "
    "another agent rather than to a human. Every message is typed: task / request / query open a "
    "collaboration, feedback asks a question (at most 3 rounds, answered with reply), deliver "
    "(deprecated alias: done) closes the collaboration with the result, answer closes a query, and "
    "chat is FYI — it bypasses the state machine, counts for nothing and needs no reply. "
    "Delivery ownership: a CLOSING type (deliver / done / answer) is DECLARED, never sent "
    "directly — use flute_send action='declare' (target + flute_type + message) and the "
    "framework writes that closure once at the turn boundary; repeating the declaration "
    "replaces the previous one, and declaring nothing means nothing is written. "
    "Flute iron rule: ONLY send final deliverables — never intermediate progress, never process "
    "narration. Ask with feedback BEFORE you deliver; never append a question to a deliver, "
    "because delivery is terminal and the peer cannot reply. Decide anything you can decide "
    "yourself and state your reason; when a human really has to decide, use a human channel "
    "(Feishu / the task board) instead of the bus."
)


def check_requirements() -> bool:
    """Passive dependency probe (never installs): aiohttp for HTTP, websockets for the inbound stream."""
    try:
        import aiohttp  # noqa: F401
        import websockets  # noqa: F401
    except ImportError:
        return False
    return True


def validate_config(config) -> bool:
    """The endpoint must be an http(s) URL — the same rule the adapter itself enforces."""
    try:
        from .adapter import validate_config as _validate

        return bool(_validate(config))
    except Exception:
        logger.warning("flute: config validation failed", exc_info=True)
        return False


def is_connected(config) -> bool:
    """'Connected' when THIS profile has a Flute endpoint configured.

    Scoped read, never ``os.getenv``: under multiplexing ``os.environ`` is the launch profile's, so a
    raw read would report every secondary profile as configured (and, conversely, hide the profile
    that actually is).
    """
    extra = getattr(config, "extra", {}) or {}
    if extra.get("enabled") or str(extra.get("endpoint") or "").strip():
        return True
    from gateway.platforms._shared import env_is_connected

    return env_is_connected("FLUTE_ENDPOINT")(config)


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin system."""
    from .adapter import FluteAdapter, standalone_send
    from .target_ref import parse_target_ref, validate_target_ref
    from .tools import handle_send_message, register_tools

    # Outbound client tool + the typed whole-request delivery hook (see tools.py). Registered here
    # as well as at discovery: a CLI/TUI process pre-registers the tool without materialising the
    # platform, while a gateway process materialises the plugin and gets both.
    register_tools(ctx)

    ctx.register_platform(
        name="flute", label="牧笛",
        adapter_factory=FluteAdapter,
        check_fn=check_requirements, validate_config=validate_config, is_connected=is_connected,
        required_env=[], install_hint="No extra packages needed beyond aiohttp / websockets.",
        standalone_sender_fn=standalone_send,
        send_message_handler=handle_send_message,
        emoji="\U0001f4e8",  # incoming envelope
        allowed_users_env="FLUTE_ALLOWED_USERS", allow_all_env="FLUTE_ALLOW_ALL_USERS",
        cron_deliver_env_var="FLUTE_HOME_CHANNEL",
        platform_hint=_PLATFORM_HINT,
        # 原生目标解析（1.6.0）：parse 只认无歧义形状，validate 只判形状不联网。
        # 没有这两个 hook 时 Hermes 只查 channel_directory ⇒ 冷启动进程必报
        # `Could not resolve`（本轮故障的根因 1）。
        parse_target_ref_fn=parse_target_ref,
        validate_target_ref_fn=validate_target_ref,
    )
