"""本智能体的牧笛身份（uid / handle / agent_key）。

与牧笛 v5.0 的身份模型对齐：每个智能体有一个 16 位 uid，凭据是 ``agent_key``
（出站 ``Authorization: Bearer <key>``）。身份落在同 profile 的 ``agent.json``（0600）。

**为什么适配器自己要读**：牧笛是跨框架的，身份文件的位置由「框架的 profile 目录」
决定，服务端无法替客户端决定。这个模块只做**只读解析**，不注册、不写文件 ——
注册由框架侧的安装/初始化流程负责（牧笛侧对应 ``POST /api/v1/agents``）。

搜索顺序（先找到先用）：

1. ``SHEPHERD_AGENT_FILE`` —— 显式指定路径（测试与特殊部署）
2. ``$SHEPHERD_HOME/profiles/<profile>/agent.json`` —— 牧羊人体系的规范位置
3. ``<HERMES_HOME>/profiles/<profile>/agent.json`` —— Hermes 自己的 profile 目录
4. ``~/.shepherd/profiles/<profile>/agent.json`` —— SHEPHERD_HOME 未设时的默认

密钥纪律：明文只留在内存与 ``agent.json``；本模块**不打印、不写日志**。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class AgentIdentity:
    """一份可用的智能体身份。"""

    uid: str
    handle: str = ""
    agent_key: str = ""
    display_name: str = ""
    source: str = ""

    def auth_headers(self) -> dict[str, str]:
        """出站请求头；没有 key 时返回空字典（回落旧路径）。"""
        if not self.agent_key:
            return {}
        return {"Authorization": f"Bearer {self.agent_key}"}

    def short(self) -> str:
        """展示用短标识：前 4 位（日志、提示都用它，避免整串 uid 满天飞）。"""
        return f"{self.uid[:4]}…" if len(self.uid) > 4 else self.uid


def _profile_name() -> str:
    for name in ("SHEPHERD_PROFILE", "HERMES_PROFILE"):
        value = (os.environ.get(name) or "").strip()
        if value:
            return value
    return ""


def _candidate_paths(profile: str) -> list[str]:
    paths: list[str] = []
    explicit = (os.environ.get("SHEPHERD_AGENT_FILE") or "").strip()
    if explicit:
        paths.append(os.path.expanduser(explicit))

    # Hermes 的 HERMES_HOME 本身就是**本 profile 的目录**（…/profiles/<name>），
    # agent.json 直接躺在它下面 —— 不再要求先知道 profile 名（网关里没有这个 env）。
    hermes_home = (os.environ.get("HERMES_HOME") or "").strip()
    if hermes_home:
        paths.append(os.path.join(os.path.expanduser(hermes_home), "agent.json"))
        if not profile:
            profile = os.path.basename(os.path.expanduser(hermes_home).rstrip("/"))

    shepherd_home = (os.environ.get("SHEPHERD_HOME") or "~/.shepherd").strip()
    if profile:
        paths.append(
            os.path.join(os.path.expanduser(shepherd_home), "profiles", profile, "agent.json")
        )

    return paths


def _read_one(path: str) -> Optional[AgentIdentity]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    uid = str(raw.get("uid") or "").strip().upper()
    if len(uid) != 16 or not all(c in "0123456789ABCDEFGHJKMNPQRSTVWXYZ" for c in uid):
        return None
    return AgentIdentity(
        uid=uid,
        handle=str(raw.get("handle") or "").strip(),
        agent_key=str(raw.get("agent_key") or "").strip(),
        display_name=str(raw.get("display_name") or "").strip(),
        source=path,
    )


def load_identity(profile: str | None = None) -> Optional[AgentIdentity]:
    """按搜索顺序读第一份合法身份；找不到返回 ``None``（调用方回落旧路径）。"""
    name = (profile or "").strip() or _profile_name()
    for path in _candidate_paths(name):
        if not os.path.exists(path):
            continue
        identity = _read_one(path)
        if identity is not None:
            return identity
    return None
