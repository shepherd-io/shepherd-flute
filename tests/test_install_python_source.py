"""解释器来源的验收（Python 3.14.7 · 复用牧羊人 · 自己的内置包 · 显式指定）。

为什么单独一个文件
    这是**跨仓契约**（牧羊人写 `install.json`、牧笛读它），判据必须落在「安装器实际
    怎么解析解释器」上，而不是看代码里有没有那几行字。全部用例走 `--dry-run`（只读、
    零落盘）或 doctor（只读），因此不需要 git / 网络 / 用户级 systemd，CI 上稳定可跑。

桩解释器
    版本闸门只看 `python3 -V` 的自报；用一个只回 `Python <版本>` 的脚本就能把
    「命中 / 不命中」两条分支都摆出来，不依赖跑测试的那台机器装了什么。

顺序（与设计第八节一致）
    FLUTE_PYTHON → 牧羊人的 install.json → 牧笛自己的内置包 → 自取 uv + uv python install
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"
BOOTSTRAP_SH = REPO_ROOT / "dist" / "bootstrap-install.sh"

PIN = "3.14.7"


# ══════════════════════════════════════════════════════════════════════
# helpers
# ══════════════════════════════════════════════════════════════════════


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _stub_python(path: Path, version: str) -> Path:
    """只回答 `-V` 的桩解释器 —— 版本闸门唯一看的就是这句自报。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/usr/bin/env bash\n"
        'case "${1:-}" in\n'
        f'  -V|--version) echo "Python {version}" ;;\n'
        '  *) exit 0 ;;\n'
        "esac\n"
    )
    path.chmod(0o755)
    return path


def _stub_uv(path: Path, version: str = "0.12.3") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f'#!/usr/bin/env bash\necho "uv {version}"\n')
    path.chmod(0o755)
    return path


def _env(home: Path, extra: dict | None = None) -> dict:
    env = {**os.environ, "HOME": str(home), "FLUTE_HOME": str(home / ".shepherd-flute")}
    # 外层 shell / CI 的同名变量不许漏进来（否则用例形态由运行环境决定）
    for k in (
        "FLUTE_REPO_URL", "FLUTE_UV_URL", "FLUTE_UV_SHA256", "FLUTE_UV_MIRROR",
        "FLUTE_PYTHON", "FLUTE_BUNDLE", "FLUTE_BUNDLE_PIN_FILE", "SHEPHERD_HOME",
        "FLUTE_DEPS_ONLINE", "UV_CACHE_DIR", "UV_OFFLINE",
        "FLUTE_INSTALL_LANG",
    ):
        env.pop(k, None)
    env["FLUTE_INSTALL_LANG"] = "zh"   # 这些用例断言中文 UX ⇒ 显式钉住（默认已改为 en）
    env.update(extra or {})
    return env


def _run(tmp_path: Path, *args: str, extra_env: dict | None = None,
         timeout: int = 120) -> subprocess.CompletedProcess:
    home = tmp_path / "home"
    home.mkdir(parents=True, exist_ok=True)
    return subprocess.run(
        ["bash", str(INSTALL_SH), *args],
        capture_output=True, text=True, check=False, stdin=subprocess.DEVNULL,
        env=_env(home, extra_env), cwd=str(tmp_path), timeout=timeout,
    )


def _out(proc: subprocess.CompletedProcess) -> str:
    return proc.stdout + proc.stderr


def _dry_args(tmp_path: Path) -> list[str]:
    """dry-run 只读：落点全部挪到 tmp（不碰真实单元目录、不占固定端口）。"""
    return [
        "--dry-run",
        "--dir", str(tmp_path / "app"),
        "--data-dir", str(tmp_path / "data"),
        "--unit-dir", str(tmp_path / "units"),
        "--unit-name", "flute-pytest-src",
        "--port", str(_free_port()),
    ]


def _shepherd_home(tmp_path: Path, *, py_version: str = PIN, runtime: str = "bundled",
                   with_uv: bool = True, with_cache: bool = True,
                   root: Path | None = None) -> Path:
    """按**牧羊人安装器实际写出的格式**造一份 install.json（跨仓契约的样本）。"""
    sh = root if root is not None else (tmp_path / "shepherd")
    sh.mkdir(parents=True, exist_ok=True)
    tools = sh / "tools"
    py = _stub_python(tools / "python-3.14.7-linux-x64" / "bin" / "python3", py_version)
    uv = _stub_uv(tools / "uv-0.12.3-linux-x64" / "uv") if with_uv else Path("")
    cache = tools / "uv-cache"
    if with_cache:
        cache.mkdir(parents=True, exist_ok=True)
    marker = {
        "schema": 1,
        "installed_at": "2026-11-05T09:00:00+08:00",
        "shepherd_version": "0.1.0",
        "runtime": runtime,
        "target": "linux-x86_64",
        "python": {"version": py_version, "path": str(py), "entry": "python-3.14.7-linux-x64"},
        "uv": {"version": "0.12.3", "path": str(uv)},
        "venv": {"path": str(sh / ".venv"), "python": str(sh / ".venv/bin/python")},
        "uv_cache": str(cache),
        "requirements": str(sh / "requirements.lock.txt"),
        "bundle": {"sha256": "0" * 64, "expected": "0" * 64,
                   "source": "/tmp/b.tar.zst", "built_at": "2026-11-05T08:00:00Z"},
    }
    marker_path = sh / "install.json"
    marker_path.write_text(json.dumps(marker, indent=2, ensure_ascii=False) + "\n")
    return sh


# ══════════════════════════════════════════════════════════════════════
# ① FLUTE_PYTHON 显式指定：优先，但版本必须对
# ══════════════════════════════════════════════════════════════════════


def test_explicit_flute_python_is_used(tmp_path):
    py = _stub_python(tmp_path / "bin" / "python3.14", PIN)
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"FLUTE_PYTHON": str(py)})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "FLUTE_PYTHON 显式指定" in out, out
    assert f"Python {PIN}" in out, out
    # dry-run 仍是零落盘
    assert not (tmp_path / "app").exists()
    assert not (tmp_path / "home" / ".shepherd-flute").exists()


def test_explicit_flute_python_wrong_version_fails_loudly(tmp_path):
    """显式指定但版本不符 ⇒ **硬报错**（不悄悄换成牧羊人 / 内置包 —— 用户说了算）。"""
    py = _stub_python(tmp_path / "bin" / "python3", "3.12.11")
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"FLUTE_PYTHON": str(py)})
    out = _out(proc)
    assert proc.returncode == 1, out
    assert "FLUTE_PYTHON 版本不符" in out, out
    assert "3.12.11" in out and PIN in out, out
    assert "复用牧羊人解释器" not in out, out


def test_explicit_flute_python_missing_fails_loudly(tmp_path):
    proc = _run(tmp_path, *_dry_args(tmp_path),
                extra_env={"FLUTE_PYTHON": str(tmp_path / "nope" / "python3")})
    out = _out(proc)
    assert proc.returncode == 1, out
    assert "不存在 / 不可执行" in out, out


# ══════════════════════════════════════════════════════════════════════
# ② 发现牧羊人：读 $SHEPHERD_HOME/install.json，命中即复用（零下载）
# ══════════════════════════════════════════════════════════════════════


def test_reuses_shepherd_interpreter(tmp_path):
    sh = _shepherd_home(tmp_path)
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"SHEPHERD_HOME": str(sh)})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert f"复用牧羊人解释器 {PIN}" in out, out
    assert "只借解释器" in out, out          # 边界：venv / 依赖 / 数据仍是牧笛自己的
    assert "未发现可复用的牧羊人" not in out, out


def test_shepherd_discovery_defaults_to_home_dot_shepherd(tmp_path):
    """未给 SHEPHERD_HOME ⇒ 按 `$HOME/.shepherd` 找（HOME 被改写时也跟着 HOME 走）。"""
    _shepherd_home(tmp_path, root=tmp_path / "home" / ".shepherd")
    proc = _run(tmp_path, *_dry_args(tmp_path))       # 不传 SHEPHERD_HOME
    out = _out(proc)
    assert proc.returncode == 0, out
    assert f"复用牧羊人解释器 {PIN}" in out, out


def test_shepherd_version_mismatch_is_not_reused(tmp_path):
    sh = _shepherd_home(tmp_path, py_version="3.12.11")
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"SHEPHERD_HOME": str(sh)})
    out = _out(proc)
    assert proc.returncode == 0, out                 # 不命中不是错误，只是继续找下一个来源
    assert "未发现可复用的牧羊人" in out, out
    assert "3.12.11" in out, out
    assert f"复用牧羊人解释器 {PIN}" not in out, out


def test_shepherd_without_install_marker_is_not_reused(tmp_path):
    sh = tmp_path / "empty-shepherd"
    sh.mkdir()
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"SHEPHERD_HOME": str(sh)})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "未发现可复用的牧羊人" in out, out
    assert "install.json 不存在" in out, out


def test_shepherd_legacy_runtime_is_not_reused(tmp_path):
    """`runtime != bundled`（旧版联网安装）⇒ 解释器不受 pin 约束，不能复用。"""
    sh = _shepherd_home(tmp_path, runtime="uv-managed")
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"SHEPHERD_HOME": str(sh)})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "未发现可复用的牧羊人" in out, out
    assert "runtime=uv-managed" in out, out


# ══════════════════════════════════════════════════════════════════════
# ③ 未命中牧羊人 ⇒ 牧笛自己的内置包
# ══════════════════════════════════════════════════════════════════════


def test_falls_back_to_own_bundle(tmp_path):
    bundle = tmp_path / "shepherd-flute-bundle-0.1.0-linux-x64.tar.zst"
    bundle.write_bytes(b"not-a-real-bundle")          # dry-run 不解压，只要路径可解析
    proc = _run(tmp_path, *_dry_args(tmp_path), extra_env={"FLUTE_BUNDLE": str(bundle)})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "牧笛内置包" in out, out
    assert str(bundle) in out, out
    assert f"复用牧羊人解释器 {PIN}" not in out, out


def test_missing_bundle_path_is_reported(tmp_path):
    proc = _run(tmp_path, *_dry_args(tmp_path),
                extra_env={"FLUTE_BUNDLE": str(tmp_path / "nope.tar.zst")})
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "FLUTE_BUNDLE 指向的文件不存在" in out, out


def test_no_source_at_all_falls_back_to_network_path(tmp_path):
    """既无牧羊人、也无内置包 ⇒ 明确写「回落到自取」（需要网络），不静默。"""
    proc = _run(tmp_path, *_dry_args(tmp_path),
                extra_env={"SHEPHERD_HOME": str(tmp_path / "no-shepherd"),
                           "FLUTE_BUNDLE_PIN_FILE": str(tmp_path / "no-pin")})
    out = _out(proc)
    assert proc.returncode == 0, out
    # 仓库里没有 dist/ 里的 bundle 时才会走到这一支；有 bundle 时以 bundle 为准
    assert ("回落到「自取 uv" in out) or ("牧笛内置包" in out), out


# ══════════════════════════════════════════════════════════════════════
# ④ doctor：解释器版本是硬判据
# ══════════════════════════════════════════════════════════════════════


def _doctor(tmp_path: Path, venv_version: str) -> subprocess.CompletedProcess:
    app = tmp_path / "app"
    (app / ".venv" / "bin").mkdir(parents=True)
    (app / "server.py").write_text("# stub\n")
    (app / "db.py").write_text("# stub\n")
    _stub_python(app / ".venv" / "bin" / "python", venv_version)
    data = tmp_path / "data"
    data.mkdir()
    return _run(
        tmp_path, "doctor",
        "--dir", str(app), "--data-dir", str(data),
        "--unit-dir", str(tmp_path / "units"), "--unit-name", "flute-pytest-doc",
        "--port", str(_free_port()),
    )


def test_doctor_ok_when_venv_python_matches_pin(tmp_path):
    out = _out(_doctor(tmp_path, PIN))
    assert f"[OK]   解释器" in out, out
    assert f"Python {PIN}" in out, out


def test_doctor_fails_when_venv_python_differs_from_pin(tmp_path):
    proc = _doctor(tmp_path, "3.12.11")
    out = _out(proc)
    assert proc.returncode == 1, out
    assert "[FAIL] 解释器" in out, out
    assert f"≠ pin Python {PIN}" in out, out
    assert "3.12.11" in out, out


# ══════════════════════════════════════════════════════════════════════
# ⑤ 独立性：安装器不读 Hermes 的运行时目录
# ══════════════════════════════════════════════════════════════════════


@pytest.mark.parametrize("path", [INSTALL_SH, BOOTSTRAP_SH])
def test_installer_never_references_hermes_runtime(path):
    body = path.read_text()
    for needle in (".hermes", "HERMES_HOME", "HERMES_AGENT_HOME"):
        assert needle not in body, f"{path.name} 出现了 Hermes 运行时引用: {needle}"


def test_pin_block_declares_exact_python():
    """版本锚点必须是**精确补丁号**（只写 3.14 会让不同机器拿到不同补丁号）。"""
    body = INSTALL_SH.read_text()
    assert 'PY_PIN="3.14.7"' in body
    assert 'PY_PIN_VERSION="3.14.7"' in body
    assert 'PY_PIN_SHA256="' in body and "3959f928" in body
