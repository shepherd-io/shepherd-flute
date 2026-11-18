#!/usr/bin/env python3
"""智能体身份原语 · Agent identity primitives（纯函数，不碰数据库）

真源：shepherd-flow/docs/design/account-identity.md §四

本模块只做三件事，别的什么都不做：
  1. **uid** —— 16 位、不可变、无语义的地址（Crockford Base32，无类型前缀）
  2. **handle** —— 人类可读短名（全局唯一由 DB 约束保证，这里只校验形状）
  3. **agent_key** —— 一次性明文凭据 + 只落库的哈希

🔴 纪律：**不对 uid 做任何解析**。它没有结构、没有前缀、没有 profile / 机器名，
   任何 `split()` / `startswith("shepherd:")` 都是错的。需要归属就查目录
   （`agent_accounts` / `agent_relations`），不在 ID 里猜。

本模块无第三方依赖、无 IO —— 所以可以放心被 db / accounts / server / 测试共用。
"""

import hashlib
import re
import secrets

# ── uid ────────────────────────────────────────────────────────────
#: Crockford Base32：0-9 + A-Z 去掉 I L O U（免 0/O、1/I、U/V 口头与手抄混淆）
UID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
UID_LENGTH = 16
#: 真源里的校验式：输入先 upper() 再校验（大小写不敏感，存储与展示统一大写）
UID_PATTERN = re.compile(r"^[0-9A-HJKMNP-TV-Z]{16}$")
UID_SPACE = len(UID_ALPHABET) ** UID_LENGTH  # 32^16 ≈ 1.2e24


class InvalidUID(ValueError):
    """uid 形状不合格（不是「查不到」，是「根本不像一个 uid」）。"""


def new_uid() -> str:
    """CSPRNG 生成一个 16 位 uid（**不编码**时间 / 机器 / 类型）。"""
    return "".join(secrets.choice(UID_ALPHABET) for _ in range(UID_LENGTH))


def normalize_uid(value) -> str:
    """输入归一化：先 `upper()`，再按真源正则校验；不合格直接抛错（不静默降级）。"""
    if not isinstance(value, str):
        raise InvalidUID(f"uid 必须是字符串（收到 {type(value).__name__}）")
    uid = value.strip().upper()
    if not UID_PATTERN.match(uid):
        raise InvalidUID(
            f"uid 形状不合格：{value!r}（需 16 位 Crockford Base32，"
            "即 0-9 与 A-Z 去掉 I L O U）"
        )
    return uid


def is_uid(value) -> bool:
    """宽松判断（用于「先试 uid、再试 handle」的解析顺序），不抛异常。"""
    try:
        normalize_uid(value)
        return True
    except InvalidUID:
        return False


def format_uid(uid: str) -> str:
    """展示分组：`9F2K-Q7M4-XPRT-6VWZ`。

    ⚠️ 只为肉眼可读；**存储不带连字符**，也不要把它当输入规范（输入仍要求 16 位连续）。
    """
    uid = normalize_uid(uid)
    return "-".join(uid[i:i + 4] for i in range(0, UID_LENGTH, 4))


# ── handle ─────────────────────────────────────────────────────────
#: 真源 §五：`^[a-z0-9][a-z0-9-]{2,31}$` —— 3~32 位，小写、数字、连字符，首字符非连字符
HANDLE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{2,31}$")


class InvalidHandle(ValueError):
    """handle 形状不合格。"""


def normalize_handle(value) -> str:
    """handle 归一化：去空白 + 小写（大小写不敏感输入），再校验形状。"""
    if not isinstance(value, str):
        raise InvalidHandle(f"handle 必须是字符串（收到 {type(value).__name__}）")
    handle = value.strip().lower()
    if not HANDLE_PATTERN.match(handle):
        raise InvalidHandle(
            f"handle 形状不合格：{value!r}（需 ^[a-z0-9][a-z0-9-]{{2,31}}$："
            "小写字母/数字/连字符，3-32 位，不能以连字符开头）"
        )
    return handle


def is_handle(value) -> bool:
    try:
        normalize_handle(value)
        return True
    except InvalidHandle:
        return False


def handle_from_legacy_id(agent_id: str) -> str:
    """把存量 `agent_id` 折成一个合法 handle 的**候选**（唯一性由 DB 兜）。

    只用于迁移/兼容注册：`test:a` → `test-a`，`p1:ttl-sender` → `p1-ttl-sender`。
    得到的结果不保证全局唯一 —— 调用方必须再用目录查重。
    """
    raw = (agent_id or "").strip().lower()
    slug = re.sub(r"[^a-z0-9]+", "-", raw).strip("-")
    slug = re.sub(r"-{2,}", "-", slug)
    if len(slug) < 3:
        slug = (slug + "-agent") if slug else "agent"
    return slug[:32].strip("-") or "agent"


# ── agent_key ──────────────────────────────────────────────────────
#: 明文前缀只为**一眼看出类型**（与 uid「不加前缀」不矛盾：前缀属于凭据，不属于地址）
AGENT_KEY_PREFIX = "flute_ak_"
AGENT_KEY_BYTES = 24  # 192 bit ⇒ 48 位十六进制明文


def new_agent_key() -> str:
    """生成一次性明文凭据。**只在这里出现一次**，落库的永远只有 `hash_agent_key()`。"""
    return AGENT_KEY_PREFIX + secrets.token_hex(AGENT_KEY_BYTES)


def hash_agent_key(key: str) -> str:
    """凭据哈希（sha256 十六进制）。

    为什么不加盐：key 本身是 192 bit CSPRNG，不存在字典/彩虹表面，
    加盐只会让「按哈希查 uid」变成「必须逐行比」。
    """
    return hashlib.sha256((key or "").strip().encode("utf-8")).hexdigest()


def looks_like_agent_key(value: str) -> bool:
    return isinstance(value, str) and value.strip().startswith(AGENT_KEY_PREFIX)


__all__ = [
    "UID_ALPHABET", "UID_LENGTH", "UID_PATTERN", "UID_SPACE",
    "InvalidUID", "new_uid", "normalize_uid", "is_uid", "format_uid",
    "HANDLE_PATTERN", "InvalidHandle", "normalize_handle", "is_handle",
    "handle_from_legacy_id",
    "AGENT_KEY_PREFIX", "new_agent_key", "hash_agent_key", "looks_like_agent_key",
]
