"""适配器分发 · Adapter distribution

把「框架侧适配器」按**版本目录**存进牧笛自己的仓库，让别的实例一处取到、装完即用：

    adapters/<name>/<version>/manifest.json     ← 每个版本一份清单（**唯一真源**）
    adapters/<name>/<version>/<adapter files>   ← 原始文件，逐版本冻结、不覆盖
    adapters/<name>/<version>/install.sh        ← 该版本的安装器（随清单一起发）

三条判据（为什么这么写）
  1. **单一真源**：版本清单一律现算 —— `GET /adapters/index.json` 扫各版本目录里的
     `manifest.json` 汇总，**不入库一份静态 index.json**（两处真源 = 将来漏改一处，
     清单与实际文件不符时没人发现）。文件名单同理只认清单，不认目录里有什么。
  2. **白名单匹配，不做路径拼接**：请求里的文件名必须逐字等于清单登记过的名字
     （或 `manifest.json` / `install.sh`），`../` 之类天然不在白名单里 ⇒ 读不到
     版本目录之外的任何文件。这是**唯一**的准入判据，不靠 `realpath` 前缀比对兜底
     （前缀比对在符号链接 / 大小写 / 尾斜杠上太容易写错）。
  3. **只读、无凭据**：分发的对象是我们自己的适配器代码，不含任何实例标识
     （endpoint / agent_id / token 全在**对端**的 profile 配置里，不在代码里）。

清单字段（缺一即视为坏清单，公开接口宁可 500 也不发半份东西）：
    name / version / protocol_min / protocol_max / files{文件名: sha256}
    install_target / released_at / notes
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

#: `adapters/` 的默认位置：紧邻 server.py（分发源与代码同仓、同一次发布）
ADAPTERS_DIR = Path(__file__).resolve().parent / "adapters"

MANIFEST_NAME = "manifest.json"
INSTALL_SCRIPT = "install.sh"

#: 清单必填字段（顺序即文档顺序）
REQUIRED_FIELDS = (
    "name",
    "version",
    "protocol_min",
    "protocol_max",
    "files",
    "install_target",
    "released_at",
    "notes",
)

#: 合法的名字/版本/文件名成分：不允许路径分隔符与 `..`（防穿越，见模块 docstring 第 2 条）。
#: 允许 `_` 开头 —— 适配器包里必然有 `__init__.py` 这类文件名（与「安全」不冲突：
#: 真正的准入判据是白名单逐字匹配，本正则只是提前拦住明显不像文件名的东西）。
_SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]*$")
_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")

#: 文本类后缀按 `text/plain` 发（可直接 `curl` 看内容）；其余按二进制
_TEXT_SUFFIXES = (".py", ".sh", ".yaml", ".yml", ".json", ".md", ".txt", ".cfg", ".ini")


class AdapterError(Exception):
    """分发接口的可判读失败（路由层按 `status` 出响应，不透栈）。"""

    status = 404
    code = "adapter_error"


class AdapterNotFound(AdapterError):
    status = 404
    code = "adapter_not_found"


class AdapterFileForbidden(AdapterError):
    """文件名不在白名单里 —— 与「版本不存在」对调用方是同一件事：没有这个文件。"""

    status = 404
    code = "adapter_file_forbidden"


class AdapterManifestInvalid(AdapterError):
    """磁盘上的清单坏了（缺字段 / 哈希形状不对 / 与目录名不一致）→ 500，不猜。"""

    status = 500
    code = "adapter_manifest_invalid"


def is_safe_component(value: str) -> bool:
    """单个路径成分是否安全：非空、无分隔符、不含 `.` / `..` 段。"""
    return (
        bool(value)
        and ".." not in value
        and _SAFE_COMPONENT.match(value) is not None
        and value not in (".", "..")
    )


def version_key(version: str) -> Tuple[int, ...]:
    """版本排序键。`1.10.0` 要排在 `1.9.0` 之后 ⇒ 逐段按数字比，非数字段记 0。"""
    parts: List[int] = []
    for chunk in str(version).split("."):
        parts.append(int(chunk) if chunk.isdigit() else 0)
    return tuple(parts)


def _adapter_dir(name: str, version: str, root: Optional[Path] = None) -> Path:
    base = Path(root) if root is not None else ADAPTERS_DIR
    return base / name / version


def load_manifest(name: str, version: str, root: Optional[Path] = None) -> Dict[str, Any]:
    """读并校验一个版本的清单。错误一律抛 `AdapterError` 的子类（带 status）。"""
    if not is_safe_component(name) or not is_safe_component(version):
        raise AdapterNotFound(f"unknown adapter: {name}/{version}")

    path = _adapter_dir(name, version, root) / MANIFEST_NAME
    if not path.is_file():
        raise AdapterNotFound(f"unknown adapter version: {name}/{version}")

    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise AdapterManifestInvalid(f"{name}/{version}: manifest unreadable ({exc})") from exc
    if not isinstance(manifest, dict):
        raise AdapterManifestInvalid(f"{name}/{version}: manifest is not an object")

    missing = [field for field in REQUIRED_FIELDS if field not in manifest]
    if missing:
        raise AdapterManifestInvalid(f"{name}/{version}: manifest missing {', '.join(missing)}")

    # 清单自述的名字/版本必须与所在目录一致 —— 目录被手改过、或文件放错位置时，
    # 宁可报错也不要把 A 版本的文件当成 B 版本发出去。
    if manifest["name"] != name or manifest["version"] != version:
        raise AdapterManifestInvalid(
            f"{name}/{version}: manifest declares {manifest['name']}/{manifest['version']}"
        )

    files = manifest["files"]
    if not isinstance(files, dict) or not files:
        raise AdapterManifestInvalid(f"{name}/{version}: manifest files must be a non-empty object")
    for filename, digest in files.items():
        if not is_safe_component(filename):
            raise AdapterManifestInvalid(f"{name}/{version}: unsafe file name {filename!r}")
        if not isinstance(digest, str) or not _SHA256_HEX.match(digest):
            raise AdapterManifestInvalid(
                f"{name}/{version}: {filename} has no sha256 (lowercase hex, 64 chars)"
            )

    return manifest


def list_versions(name: str, root: Optional[Path] = None) -> List[str]:
    """某个适配器已发布的版本（有清单的目录才算；升序）。"""
    if not is_safe_component(name):
        return []
    base = (Path(root) if root is not None else ADAPTERS_DIR) / name
    if not base.is_dir():
        return []
    versions = [
        child.name
        for child in base.iterdir()
        if child.is_dir()
        and is_safe_component(child.name)
        and (child / MANIFEST_NAME).is_file()
    ]
    return sorted(versions, key=version_key)


def index(root: Optional[Path] = None) -> Dict[str, Any]:
    """`GET /adapters/index.json` 的响应体 —— 由磁盘清单现算，不留第二份真源。

    `versions` 升序；`latest` = 最高版本（无版本时为 `None`）。
    """
    base = Path(root) if root is not None else ADAPTERS_DIR
    names: List[str] = []
    if base.is_dir():
        names = sorted(
            child.name
            for child in base.iterdir()
            if child.is_dir() and is_safe_component(child.name)
        )
    adapters = []
    for name in names:
        versions = list_versions(name, base)
        if not versions:
            continue
        adapters.append({"name": name, "versions": versions, "latest": versions[-1]})
    return {"adapters": adapters}


def allowed_files(manifest: Dict[str, Any]) -> set:
    """可下载的文件名白名单：清单登记的文件 + 清单本身 + 该版本的安装器。"""
    return set(manifest["files"]) | {MANIFEST_NAME, INSTALL_SCRIPT}


def content_type_for(filename: str) -> str:
    suffix = os.path.splitext(filename)[1].lower()
    if suffix in _TEXT_SUFFIXES:
        return "text/plain; charset=utf-8"
    return "application/octet-stream"


def read_file(
    name: str, version: str, filename: str, root: Optional[Path] = None
) -> Tuple[bytes, str]:
    """按白名单读一个分发文件 → `(bytes, content_type)`。

    先把清单校验过（见模块 docstring 第 1 条：文件名单只认清单），再逐字比对文件名。
    **任何**不在白名单里的名字（含 `../server.py`）都是 404，不做路径拼接。
    """
    manifest = load_manifest(name, version, root)
    if filename not in allowed_files(manifest):
        raise AdapterFileForbidden(f"file not published: {name}/{version}/{filename}")

    path = _adapter_dir(name, version, root) / filename
    if not path.is_file():
        # 清单登记了但磁盘上没有 = 发布不完整（不是调用方的错）→ 500
        raise AdapterManifestInvalid(f"{name}/{version}: {filename} listed but missing on disk")
    try:
        return path.read_bytes(), content_type_for(filename)
    except OSError as exc:
        raise AdapterManifestInvalid(f"{name}/{version}: {filename} unreadable ({exc})") from exc


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_version(name: str, version: str, root: Optional[Path] = None) -> List[str]:
    """核对磁盘文件与清单哈希 → 不一致项列表（空 = 一致）。

    发布后自检用：清单说一套、文件是另一套时，别的实例装上去就是坏适配器。
    """
    manifest = load_manifest(name, version, root)
    problems: List[str] = []
    for filename, expected in sorted(manifest["files"].items()):
        path = _adapter_dir(name, version, root) / filename
        if not path.is_file():
            problems.append(f"{filename}: missing")
        elif sha256_of(path) != expected:
            problems.append(f"{filename}: sha256 mismatch")
    for extra in (MANIFEST_NAME, INSTALL_SCRIPT):
        if not (_adapter_dir(name, version, root) / extra).is_file():
            problems.append(f"{extra}: missing")
    return problems
