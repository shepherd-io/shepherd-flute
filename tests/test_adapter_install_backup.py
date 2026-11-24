"""牧笛 Hermes 适配器 1.6.0 · 安装器把备份移出插件扫描树

为什么这组测试必须存在（根因 ②）
    Hermes 的 `hermes_cli.plugins_discovery.scan_directory` 按目录递归收 `plugin.yaml`。
    1.5.0 及更早的安装器把备份写成 `$TARGET.bak.<时间戳>` —— 就在扫描树里，于是
    `platforms/flute` 与 `platforms/flute.bak.<ts>` 两个目录**都**会被发现（去重按
    key，两个 key 不同 ⇒ 拦不住），随后两次 `register_platform(name="flute")`，
    而 `PlatformRegistry.register` 是 **last-writer-wins**，`sorted()` 又让
    `flute.bak.*` **后**注册 ⇒ **实际加载的是备份里的旧代码**。
    「改了正式目录不生效」就是这么来的。

本文件钉住三条：
    1. 装两遍（第二遍前把目标目录改脏，保证真的走覆盖路径）⇒ 扫描树里**只有** `flute`，
       备份落在 `$FLUTE_BACKUP_ROOT` 下
    2. 已污染现场（预置 `flute.bak.<ts>` + 改过的旧代码）⇒ 安装后残留被**搬走**、
       内容不丢、目标目录哈希与 manifest 逐字一致
    3. 已是该版本时重跑 ⇒ 不再新增备份（幂等）

隔离纪律（这条踩过）
    安装器的落点由 `HERMES_AGENT_HOME` 决定，备份由 `HOME` / `FLUTE_BACKUP_ROOT` 决定。
    **每个用例都必须显式指向 tmp**：早先有一版用例直接跑老版本 `install.sh`，结果装进了
    真机的 `$HERMES_AGENT_HOME`（还在扫描树里留了个 `.bak`）。这里用 `_install()` 统一
    注入三个环境变量，调用方拿不到「默认落点」。
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
VERSION = "1.6.0"
VERSION_DIR = REPO_ROOT / "adapters" / "hermes" / VERSION
INSTALL_SH = VERSION_DIR / "install.sh"
MANIFEST = json.loads((VERSION_DIR / "manifest.json").read_text(encoding="utf-8"))


# ══════════════════════════════════════════════════════════════════════
# helpers
# ══════════════════════════════════════════════════════════════════════

def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Sandbox:
    """一次安装现场：home / 落点 / 备份根 全在 tmp 里。"""

    def __init__(self, root: Path):
        self.root = root
        self.home = root / "hermes-agent"
        self.fake_home = root / "fake-home"
        self.fake_home.mkdir(parents=True, exist_ok=True)
        self.target = self.home / "plugins" / "platforms" / "flute"
        self.platforms = self.target.parent
        # 默认备份根 = `$HOME/.hermes/plugin-backups/flute`（这里 $HOME 是沙箱的假 home）
        self.backup_root = self.fake_home / ".hermes" / "plugin-backups" / "flute"
        self.platforms.mkdir(parents=True, exist_ok=True)

    def install(self, *, backup_root: Path | None = None) -> subprocess.CompletedProcess:
        env = {
            **os.environ,
            "HERMES_AGENT_HOME": str(self.home),
            "HOME": str(self.fake_home),
        }
        # 不给 FLUTE_BACKUP_ROOT 时走脚本默认值（同一句 `$HOME/...`）——这才是本机默认现场
        env.pop("FLUTE_BACKUP_ROOT", None)
        if backup_root is not None:
            env["FLUTE_BACKUP_ROOT"] = str(backup_root)
        # 本地模式：不给 BASE（本目录有 manifest.json，不联网）
        env.pop("FLUTE_BASE", None)
        return subprocess.run(
            ["bash", str(INSTALL_SH)],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
            stdin=subprocess.DEVNULL,
            timeout=120,
        )

    def platform_entries(self) -> list[str]:
        return sorted(p.name for p in self.platforms.iterdir())

    def backup_entries(self, backup_root: Path | None = None) -> list[str]:
        root = backup_root or self.backup_root
        return sorted(p.name for p in root.iterdir()) if root.is_dir() else []

    def write_stale_tree(self) -> Path:
        """造一个「已污染现场」：正式目录是改过的旧代码 + 扫描树里一个 .bak 残留。"""
        self.target.mkdir(parents=True, exist_ok=True)
        (self.target / "adapter.py").write_text("# OLD-LIVE-CODE\n", encoding="utf-8")
        (self.target / "plugin.yaml").write_text("name: flute-platform\nversion: 1.0.0\n",
                                                 encoding="utf-8")
        stale = self.platforms / "flute.bak.20260101000000"
        stale.mkdir(parents=True, exist_ok=True)
        (stale / "adapter.py").write_text("# STALE-BACKUP-CODE\n", encoding="utf-8")
        (stale / "plugin.yaml").write_text("name: flute-platform\nversion: 0.9.0\n",
                                           encoding="utf-8")
        return stale


def _out(proc: subprocess.CompletedProcess) -> str:
    return proc.stdout + proc.stderr


# ══════════════════════════════════════════════════════════════════════
# 7 · 重复安装：扫描树里只有一个 flute，备份落在树外
# ══════════════════════════════════════════════════════════════════════

def test_install_twice_leaves_only_the_flute_directory(tmp_path):
    box = Sandbox(tmp_path)

    first = box.install()
    assert first.returncode == 0, _out(first)
    assert box.platform_entries() == ["flute"], box.platform_entries()
    assert box.backup_entries() == [], "首次安装（无旧目录）不该产生备份"
    for filename, digest in MANIFEST["files"].items():
        assert _sha256(box.target / filename) == digest, filename

    # 把目标目录改脏 ⇒ 第二遍真的走「备份 + 覆盖」路径（否则只测到早退分支）
    marker = "# LOCAL-DRIFT-BEFORE-REINSTALL\n"
    with (box.target / "adapter.py").open("a", encoding="utf-8") as handle:
        handle.write(marker)

    second = box.install()
    assert second.returncode == 0, _out(second)
    assert box.platform_entries() == ["flute"], box.platform_entries()
    backups = box.backup_entries()
    assert len(backups) == 1, backups
    assert backups[0].startswith("flute."), backups
    # 备份里是**被覆盖前**的那份（带 drift 标记），不是新装的
    assert marker in (box.backup_root / backups[0] / "adapter.py").read_text(encoding="utf-8")
    # 目标目录已恢复成清单里的字节
    for filename, digest in MANIFEST["files"].items():
        assert _sha256(box.target / filename) == digest, filename

    # 第三遍：已是该版本 ⇒ 早退，不新增备份
    third = box.install()
    assert third.returncode == 0, _out(third)
    assert "已是" in _out(third), _out(third)
    assert box.backup_entries() == backups
    assert box.platform_entries() == ["flute"]


def test_backup_root_is_outside_the_plugin_scan_tree(tmp_path):
    """备份根默认取 `$HOME/.hermes/plugin-backups/flute`，**不在**任何扫描根内。"""
    box = Sandbox(tmp_path)
    box.write_stale_tree()
    proc = box.install()
    assert proc.returncode == 0, _out(proc)
    assert box.backup_entries(), "存量残留应当被搬进备份根"
    backup_root = box.backup_root.resolve()
    scan_root = box.platforms.resolve()
    assert scan_root not in backup_root.parents
    # 顺带钉住设计里点名不能放的位置
    assert ".backups" not in str(backup_root)


# ══════════════════════════════════════════════════════════════════════
# 8 · 已污染现场：残留搬走、数据不丢、哈希与清单一致
# ══════════════════════════════════════════════════════════════════════

def test_polluted_tree_is_migrated_and_buttoned_up(tmp_path):
    box = Sandbox(tmp_path)
    stale = box.write_stale_tree()
    stale_text = (stale / "adapter.py").read_text(encoding="utf-8")

    proc = box.install()
    assert proc.returncode == 0, _out(proc)

    # ① 扫描树里只剩正式目录（Hermes 的 scan_directory 只会发现一个 flute 插件）
    assert box.platform_entries() == ["flute"], box.platform_entries()
    assert not (box.platforms / "flute.bak.20260101000000").exists()

    # ② 残留被**搬**走而不是删掉：内容一字不差
    migrated = box.backup_root / "flute.bak.20260101000000"
    assert migrated.is_dir(), box.backup_entries()
    assert (migrated / "adapter.py").read_text(encoding="utf-8") == stale_text

    # ③ 目标目录 = 1.6.0 的字节（与清单逐字一致），旧代码不残留
    for filename, digest in MANIFEST["files"].items():
        assert _sha256(box.target / filename) == digest, filename
    assert "OLD-LIVE-CODE" not in (box.target / "adapter.py").read_text(encoding="utf-8")

    # ④ 输出要能让人读懂「搬了哪一条」，运维才知道回滚路径变了
    out = _out(proc)
    assert "已搬出扫描树" in out, out
    assert "plugin-backups" in out, out


def test_migration_is_idempotent(tmp_path):
    """跑第二遍不该报错、不该重复搬（搬过就没了 ⇒ 循环自然空转）。"""
    box = Sandbox(tmp_path)
    box.write_stale_tree()
    first = box.install()
    assert first.returncode == 0, _out(first)
    migrated = box.backup_entries()

    second = box.install()
    assert second.returncode == 0, _out(second)
    assert "已搬出扫描树" not in _out(second)
    assert box.backup_entries() == migrated
    assert box.platform_entries() == ["flute"]


def test_custom_backup_root_is_respected(tmp_path):
    """`FLUTE_BACKUP_ROOT` 可覆盖（运维把备份放到别处时不许偷偷写回默认路径）。"""
    box = Sandbox(tmp_path)
    custom = tmp_path / "custom-backups"
    box.write_stale_tree()
    proc = box.install(backup_root=custom)
    assert proc.returncode == 0, _out(proc)
    assert (custom / "flute.bak.20260101000000").is_dir()
    assert not box.backup_root.exists()
    assert box.platform_entries() == ["flute"]


def test_manifest_version_matches_adapter_and_plugin(tmp_path):
    """version 四处同源：目录名 / manifest / plugin.yaml / adapter.ADAPTER_VERSION。"""
    assert VERSION_DIR.name == MANIFEST["version"] == VERSION
    import re

    adapter_py = (VERSION_DIR / "adapter.py").read_text(encoding="utf-8")
    assert re.search(r'^ADAPTER_VERSION = "1\.6\.0"$', adapter_py, re.MULTILINE)
    plugin_yaml = (VERSION_DIR / "plugin.yaml").read_text(encoding="utf-8")
    assert re.search(r"^version: 1\.6\.0$", plugin_yaml, re.MULTILINE)
    assert MANIFEST["files"]
    for filename, digest in MANIFEST["files"].items():
        assert _sha256(VERSION_DIR / filename) == digest, filename


def test_hermes_plugin_discovery_sees_exactly_one_flute(tmp_path):
    """把判据提到 Hermes 自己的发现函数上：装完只会发现**一个** `flute` 平台。

    这才是根因 ② 的现场判据 —— 数目录只是它的替身。`scan_directory` 按目录递归收
    `plugin.yaml`，两个 key（`platforms/flute` / `platforms/flute.bak.<ts>`）不会去重，
    随后 last-writer-wins 让备份里的旧代码生效。
    """
    hermes_home = Path(
        os.environ.get("HERMES_AGENT_HOME") or (Path.home() / ".hermes" / "hermes-agent")
    )
    if not (hermes_home / "hermes_cli" / "plugins_discovery.py").is_file():
        pytest.skip("找不到 Hermes 的 plugins_discovery ⇒ 真发现不可判读，明确跳过")
    if str(hermes_home) not in sys.path:
        sys.path.append(str(hermes_home))  # 追加：仓库自己的模块仍优先
    discovery = importlib.import_module("hermes_cli.plugins_discovery")

    box = Sandbox(tmp_path)
    box.write_stale_tree()          # 先把「备份留在扫描树里」的现场摆出来
    before = discovery.scan_directory(box.platforms, "plugin")
    assert len(before) == 2, "前置现场不成立：扫描树里应当有两个 flute 平台"

    proc = box.install()
    assert proc.returncode == 0, _out(proc)

    after = discovery.scan_directory(box.platforms, "plugin")
    assert len(after) == 1, [m.path for m in after]
    assert after[0].name == "flute-platform"
    assert Path(after[0].path).resolve() == box.target.resolve()


def test_installed_copy_registers_both_target_hooks(tmp_path):
    """装完即用：从**装出来的**目录 import 插件并注册，两个 hook 必须在。

    这一条串起「清单 → 落盘 → import → 注册」：`target_ref.py` 若漏在清单/落盘之外，
    这里会直接 ImportError —— 正是「装上的文件和源码不一致」这类故障的形状。
    """
    hermes_home = Path(
        os.environ.get("HERMES_AGENT_HOME") or (Path.home() / ".hermes" / "hermes-agent")
    )
    if not (hermes_home / "gateway" / "platform_registry.py").is_file():
        pytest.skip("找不到 Hermes 源码 ⇒ 插件包无法 import，明确跳过")

    box = Sandbox(tmp_path)
    proc = box.install()
    assert proc.returncode == 0, _out(proc)
    assert (box.target / "target_ref.py").is_file(), "清单里的 target_ref.py 没落盘"

    package = "flute_installed_160"
    alias_root = tmp_path / "pkg"
    alias_root.mkdir()
    (alias_root / package).symlink_to(box.target, target_is_directory=True)
    sys.path.append(str(hermes_home))
    sys.path.insert(0, str(alias_root))
    try:
        module = importlib.import_module(package)
        captured = {}

        class FakeCtx:
            def register_platform(self, **kwargs):
                captured["platform"] = kwargs

            def register_tool(self, **kwargs):
                captured.setdefault("tools", []).append(kwargs)

        module.register(FakeCtx())
        kwargs = captured["platform"]
        assert callable(kwargs.get("parse_target_ref_fn")), kwargs.keys()
        assert callable(kwargs.get("validate_target_ref_fn")), kwargs.keys()
        assert kwargs["parse_target_ref_fn"]("alpha:agent-b") == ("alpha:agent-b", None)
    finally:
        for name in [n for n in sys.modules if n == package or n.startswith(package + ".")]:
            sys.modules.pop(name, None)
        while str(alias_root) in sys.path:
            sys.path.remove(str(alias_root))
        while str(hermes_home) in sys.path:
            sys.path.remove(str(hermes_home))


def test_install_never_touches_the_live_hermes_install(tmp_path, monkeypatch):
    """隔离自证：沙箱安装只改沙箱，真机落点一个字节都不动。"""
    live = Path(
        os.environ.get("HERMES_AGENT_HOME") or (Path.home() / ".hermes" / "hermes-agent")
    ) / "plugins" / "platforms" / "flute"
    if not live.is_dir():
        pytest.skip("本机没有已装副本 ⇒ 无从判读")
    before = {p.name: _sha256(p) for p in live.iterdir() if p.is_file()}

    box = Sandbox(tmp_path)
    box.write_stale_tree()
    proc = box.install()
    assert proc.returncode == 0, _out(proc)

    after = {p.name: _sha256(p) for p in live.iterdir() if p.is_file()}
    assert after == before, "安装器动了真机的已装副本"
