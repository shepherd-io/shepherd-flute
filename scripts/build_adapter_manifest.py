#!/usr/bin/env python3
"""分发清单的构建 / 校验 —— `adapters/<name>/<version>/manifest.json`

用法
    python3 scripts/build_adapter_manifest.py --write --from <插件目录> <name> <version>
    python3 scripts/build_adapter_manifest.py --check            # 校验全部已发布版本
    python3 scripts/build_adapter_manifest.py --check <name> <version>

为什么需要这个脚本（而不是手写 manifest.json）
    清单里的 sha256 与版本号一旦手写，就会出现「文件改了、清单没改」这种**发出去才发现**
    的错误 —— 对端下载完哈希对不上是直接安装失败。所以清单由脚本按磁盘现算，并在**写入前**
    与**校验时**做同源核对（不一致就退出 1，绝不写出半份真源）：

      ① `adapter.py` 的 `ADAPTER_VERSION`（代码里人类可读的适配器版本）
      ② `plugin.yaml` 的 `version`（Hermes 插件系统读的那一份）
      ③ 版本目录名 `<version>`
      ④ `manifest.json` 的 `version`

    四者必须逐字相等。这三处本来各写一份，是最容易漏改的地方 —— 挂在这里一次拦住。

    `protocol_min` / `protocol_max` 是**适配器能对接的协议版本区间**（不是适配器版本）：
      · 默认 `protocol_min` = WS 传输面出现的协议版本（`3.0.0`）——
        更老的协议走 SSE，本适配器只连 `/ws`，谈不上兼容；
      · 默认 `protocol_max` = 打这份清单时的协议真源版本（`protocol_spec.protocol_version()`）
        —— 即「这一版适配器是照着哪版协议发的」，可用 `--protocol-max` 覆盖。

退出码: 0 = 一致; 1 = 不一致（逐条列出）; 2 = 用法错误。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import adapter_dist  # noqa: E402  （白名单/哈希口径与分发接口同一份实现）
import protocol_spec  # noqa: E402

#: 随版本目录分发的适配器文件（相对插件目录）。缺一个都不算完整发布。
ADAPTER_FILES = (
    "plugin.yaml",
    "adapter.py",
    "__init__.py",
    "ask_gateway.py",
    "identity.py",
    "tools.py",
    # 1.6.0：原生目标解析（parser / validator）。缺它 ⇒ 冷启动目标解析又退回「只查目录」。
    "target_ref.py",
)

#: 格式升级（WS 传输面）出现的协议版本 ⇒ 本适配器能对接的最老协议
DEFAULT_PROTOCOL_MIN = "3.0.0"

#: 安装落点：相对 `$HERMES_AGENT_HOME`
INSTALL_TARGET = "$HERMES_AGENT_HOME/plugins/platforms/flute"

_ADAPTER_VERSION_RE = re.compile(r'^ADAPTER_VERSION\s*=\s*"([^"]+)"', re.MULTILINE)
_PLUGIN_VERSION_RE = re.compile(r"^version:\s*(\S+)\s*$", re.MULTILINE)


def _die(message: str, code: int = 1) -> "None":
    print(f"X {message}", file=sys.stderr)
    raise SystemExit(code)


def adapter_version_of(py_file: Path) -> str:
    match = _ADAPTER_VERSION_RE.search(py_file.read_text(encoding="utf-8"))
    return match.group(1) if match else ""


def plugin_version_of(yaml_file: Path) -> str:
    match = _PLUGIN_VERSION_RE.search(yaml_file.read_text(encoding="utf-8"))
    return match.group(1) if match else ""


def read_notes(version_dir: Path) -> str:
    """`notes` 是一句话摘要，正文留在 `NOTES.md`。

    取 `NOTES.md` 里以 `summary:` 开头的那一行（单一真源：摘要跟着版本文档走，
    不用在清单里再维护一份长文本）。没有该行时退化为「标题行」。
    """
    notes_file = version_dir / "NOTES.md"
    if not notes_file.is_file():
        return ""
    title = ""
    for line in notes_file.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower().startswith("summary:"):
            return stripped[len("summary:"):].strip()
        if not title and stripped.startswith("#"):
            title = stripped.lstrip("#").strip()
    return title


def check_versions(name: str, version: str, version_dir: Path) -> "list[str]":
    """四处版本号同源核对 → 不一致项（空 = 一致）。"""
    problems = []
    py = version_dir / "adapter.py"
    yml = version_dir / "plugin.yaml"
    if not py.is_file():
        problems.append(f"{version_dir.name}: adapter.py missing")
    if not yml.is_file():
        problems.append(f"{version_dir.name}: plugin.yaml missing")
    if problems:
        return problems

    declared = {
        "adapter.py ADAPTER_VERSION": adapter_version_of(py),
        "plugin.yaml version": plugin_version_of(yml),
        "版本目录名": version,
    }
    manifest_path = version_dir / adapter_dist.MANIFEST_NAME
    if manifest_path.is_file():
        try:
            declared["manifest.json version"] = json.loads(
                manifest_path.read_text(encoding="utf-8")
            ).get("version", "")
        except ValueError:
            problems.append(f"{name}/{version}: manifest.json is not valid JSON")

    for where, value in declared.items():
        if value != version:
            problems.append(f"{name}/{version}: {where} = {value!r}（应为 {version!r}）")
    return problems


def build_manifest(
    name: str, version: str, version_dir: Path, protocol_max: str, notes: str
) -> dict:
    files = {}
    for filename in ADAPTER_FILES:
        path = version_dir / filename
        if not path.is_file():
            _die(f"{name}/{version}: 缺少分发文件 {filename}")
        files[filename] = adapter_dist.sha256_of(path)
    if not (version_dir / adapter_dist.INSTALL_SCRIPT).is_file():
        _die(f"{name}/{version}: 缺少 {adapter_dist.INSTALL_SCRIPT}")
    return {
        "name": name,
        "version": version,
        "protocol_min": DEFAULT_PROTOCOL_MIN,
        "protocol_max": protocol_max,
        "files": files,
        "install_target": INSTALL_TARGET,
        "released_at": "",
        "notes": notes,
    }


def cmd_write(args) -> int:
    version_dir = adapter_dist.ADAPTERS_DIR / args.name / args.version
    if args.source:
        source = Path(args.source).expanduser()
        if not source.is_dir():
            _die(f"源目录不存在: {source}", 2)
        version_dir.mkdir(parents=True, exist_ok=True)
        for filename in ADAPTER_FILES:
            src = source / filename
            if not src.is_file():
                _die(f"源目录缺少 {filename}: {source}", 2)
            shutil.copy2(src, version_dir / filename)
        for extra in (adapter_dist.INSTALL_SCRIPT, "NOTES.md"):
            src = source / extra
            if src.is_file():
                shutil.copy2(src, version_dir / extra)
    if not version_dir.is_dir():
        _die(f"版本目录不存在: {version_dir}", 2)

    problems = check_versions(args.name, args.version, version_dir)
    if problems:
        for line in problems:
            print(f"X {line}", file=sys.stderr)
        _die("版本号不同源，清单不写（先让四处版本号一致）", 1)

    notes = args.notes or read_notes(version_dir)
    manifest = build_manifest(
        args.name,
        args.version,
        version_dir,
        args.protocol_max or protocol_spec.protocol_version(),
        notes,
    )
    manifest["released_at"] = args.released_at or manifest["released_at"]
    if not manifest["released_at"]:
        _die("缺少 released_at（用 --released-at 指定，形如 2026-11-22）", 2)

    path = version_dir / adapter_dist.MANIFEST_NAME
    path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    print(f"OK 写入 {path.relative_to(REPO_ROOT)}")
    print(f"   files: {len(manifest['files'])} 个")
    print(f"   protocol: {manifest['protocol_min']} .. {manifest['protocol_max']}")
    return 0


def check_one(name: str, version: str) -> "list[str]":
    version_dir = adapter_dist.ADAPTERS_DIR / name / version
    if not version_dir.is_dir():
        return [f"{name}/{version}: 版本目录不存在"]
    problems = check_versions(name, version, version_dir)
    if problems:
        return problems
    try:
        problems = adapter_dist.verify_version(name, version)
    except adapter_dist.AdapterError as exc:
        return [f"{name}/{version}: {exc}"]
    # 清单里的 protocol 区间必须自洽（写反了会把「兼容」判成「不兼容」）
    manifest = adapter_dist.load_manifest(name, version)
    if adapter_dist.version_key(manifest["protocol_min"]) > adapter_dist.version_key(
        manifest["protocol_max"]
    ):
        problems.append(f"{name}/{version}: protocol_min 大于 protocol_max")
    return [f"{name}/{version}: {line}" for line in problems]


def cmd_check(args) -> int:
    if args.version and not args.name:
        _die("--check 给版本时必须同时给适配器名", 2)
    if args.name:
        targets = [(args.name, args.version)] if args.version else None
        if targets is None:
            versions = adapter_dist.list_versions(args.name)
            if not versions:
                _die(f"没有已发布版本: {args.name}", 1)
            targets = [(args.name, version) for version in versions]
    else:
        targets = [
            (entry["name"], version)
            for entry in adapter_dist.index()["adapters"]
            for version in entry["versions"]
        ]
        if not targets:
            _die("adapters/ 下没有任何已发布版本", 1)

    problems = []
    for name, version in targets:
        problems.extend(check_one(name, version))
    if problems:
        for line in problems:
            print(f"X {line}", file=sys.stderr)
        _die(f"校验失败（{len(problems)} 项）", 1)
    for name, version in targets:
        print(f"OK {name}/{version}: 版本同源 · 文件哈希与清单一致")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="构建 / 校验适配器分发清单（adapters/<name>/<version>/manifest.json）"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true", help="按磁盘现算并写入 manifest.json")
    mode.add_argument("--check", action="store_true", help="校验版本同源与文件哈希")
    parser.add_argument("name", nargs="?", help="适配器名，如 hermes")
    parser.add_argument("version", nargs="?", help="版本号，如 1.4.0")
    parser.add_argument("--from", dest="source", help="（--write）从哪里拷适配器文件")
    parser.add_argument("--protocol-max", help="（--write）适配器发布所对的协议版本")
    parser.add_argument("--released-at", help="（--write）发布日期，形如 2026-11-22")
    parser.add_argument("--notes", help="（--write）该版本说明（默认取 NOTES.md）")
    args = parser.parse_args(argv)

    if args.write:
        if not args.name or not args.version:
            _die("--write 需要 <name> <version>", 2)
        return cmd_write(args)
    return cmd_check(args)


if __name__ == "__main__":
    raise SystemExit(main())
