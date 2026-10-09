"""牧笛自带安装器的验收（scripts/install.sh + dist/bootstrap-install.sh）。

分层（为什么不是全跑端到端）
    · **静态面（默认跑）**：用法 / 退出码语义（0/1/2，且 2 必须「在任何落盘之前」）、
      `--dry-run` 零落盘、doctor 只读且不泄漏令牌、引导件的**参数与退出码透传**
      （本地 stub 仓**真跑 git clone**）—— 任意 CI 上都能稳定判读，不依赖网络。
    · **落盘面（FLUTE_INSTALL_E2E=1 才跑）**：真装一遍（自取 uv + 自取 Python + 装
      websockets + 起用户级单元）→ 端口通 / API 200 / doctor 全绿 → 幂等 → `--uninstall`。
      默认不跑：需要网络与用户级 systemd，属「真机验收」。

全部用例跑在 tmp 上：不碰 `$FLUTE_HOME`、不占固定端口、不动真实单元目录
（E2E 除外 —— 它必须落在 systemd 能搜到的目录才叫「真起服务」，且用唯一单元名 + 收尾卸载）。
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"
BOOTSTRAP_SH = REPO_ROOT / "dist" / "bootstrap-install.sh"

#: 落盘级（真装）用例要网络与用户级 systemd ⇒ 默认不跑
E2E = bool(os.environ.get("FLUTE_INSTALL_E2E"))
e2e_only = pytest.mark.skipif(
    not E2E, reason="落盘级用例要网络（自取 uv / 装依赖）⇒ 设 FLUTE_INSTALL_E2E=1 才跑"
)


# ══════════════════════════════════════════════════════════════════════
# helpers
# ══════════════════════════════════════════════════════════════════════


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _free_port_pair() -> tuple[int, int]:
    """连着的两个空闲端口（HTTP 与 WS 都别撞上别人）。"""
    while True:
        a = _free_port()
        b = _free_port()
        if b != a and b != a + 1 and a != b + 1:
            return a, b


def _env(home: Path, extra: dict | None = None) -> dict:
    env = {
        **os.environ,
        "HOME": str(home),
        "FLUTE_HOME": str(home / ".shepherd-flute"),
    }
    # 打桩/权限开关不许从外层环境漏进来（否则用例形态由运行者的 shell 决定）
    for k in ("FLUTE_REPO_URL", "FLUTE_UV_URL", "FLUTE_UV_SHA256", "FLUTE_UV_MIRROR"):
        env.pop(k, None)
    env.update(extra or {})
    return env


def _run(
    tmp_path: Path,
    *args: str,
    home: Path | None = None,
    extra_env: dict | None = None,
    timeout: int = 180,
) -> subprocess.CompletedProcess:
    home = home or (tmp_path / "home")
    home.mkdir(parents=True, exist_ok=True)
    return subprocess.run(
        ["bash", str(INSTALL_SH), *args],
        capture_output=True,
        text=True,
        check=False,
        stdin=subprocess.DEVNULL,
        env=_env(home, extra_env),
        cwd=str(tmp_path),
        timeout=timeout,
    )


def _run_bootstrap(
    tmp_path: Path,
    *args: str,
    extra_env: dict | None = None,
    timeout: int = 180,
) -> subprocess.CompletedProcess:
    home = tmp_path / "boot-home"
    home.mkdir(parents=True, exist_ok=True)
    return subprocess.run(
        ["bash", str(BOOTSTRAP_SH), *args],
        capture_output=True,
        text=True,
        check=False,
        stdin=subprocess.DEVNULL,
        env=_env(home, extra_env),
        cwd=str(tmp_path),
        timeout=timeout,
    )


def _out(proc: subprocess.CompletedProcess) -> str:
    return proc.stdout + proc.stderr


def _isolated_unit_args(tmp_path: Path, port: int, unit: str = "flute-pytest-x") -> list[str]:
    """把落点全部挪到 tmp：不碰真实单元目录、不占固定端口。"""
    return [
        "--dir", str(tmp_path / "app"),
        "--data-dir", str(tmp_path / "data"),
        "--unit-dir", str(tmp_path / "units"),
        "--unit-name", unit,
        "--port", str(port),
    ]


def _make_stub_repo(root: Path, rc: int) -> Path:
    """本地 stub 仓：`scripts/install.sh` 只回显参数并按给定码退出。

    引导件的判据落在「桩**真被执行**」上 —— 参数透传与退出码透传各自可辨。
    """
    repo = root / "stubrepo"
    (repo / "scripts").mkdir(parents=True, exist_ok=True)
    stub = repo / "scripts" / "install.sh"
    stub.write_text(f'#!/usr/bin/env bash\necho "STUB-ARGS: $*"\nexit {rc}\n')
    stub.chmod(0o755)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True)
    subprocess.run(
        ["git", "-c", "user.email=stub@example.com", "-c", "user.name=stub",
         "commit", "-q", "-m", "stub"],
        cwd=repo, check=True,
    )
    return repo


def _have_user_systemd() -> bool:
    if shutil.which("systemctl") is None:
        return False
    return subprocess.run(
        ["systemctl", "--user", "show-environment"],
        capture_output=True, check=False,
    ).returncode == 0


# ══════════════════════════════════════════════════════════════════════
# 用法 / 退出码（exit 2 必须在任何落盘之前）
# ══════════════════════════════════════════════════════════════════════


def test_help_prints_usage_and_exits_zero(tmp_path):
    proc = _run(tmp_path, "--help")
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "用法 · Usage" in out
    assert "退出码" in out


def test_unknown_flag_is_usage_error_without_writing_anything(tmp_path):
    proc = _run(tmp_path, "--nope")
    out = _out(proc)
    assert proc.returncode == 2, out
    assert "未知参数" in out
    assert not (tmp_path / "home" / ".shepherd-flute").exists()


def test_purge_without_uninstall_is_usage_error(tmp_path):
    proc = _run(tmp_path, "--purge")
    out = _out(proc)
    assert proc.returncode == 2, out
    assert "--purge 只能与 --uninstall 同用" in out


def test_uninstall_with_dry_run_is_usage_error(tmp_path):
    proc = _run(tmp_path, "--uninstall", "--dry-run")
    assert proc.returncode == 2, _out(proc)


def test_non_numeric_port_is_usage_error(tmp_path):
    proc = _run(tmp_path, "--port", "abc")
    out = _out(proc)
    assert proc.returncode == 2, out
    assert "--port 必须是数字" in out


def test_port_equal_to_ws_port_is_usage_error(tmp_path):
    proc = _run(tmp_path, "--port", "9999", "--ws-port", "9999")
    out = _out(proc)
    assert proc.returncode == 2, out
    assert "不能相同" in out


def test_unit_name_with_slash_is_usage_error(tmp_path):
    proc = _run(tmp_path, "--unit-name", "a/b")
    assert proc.returncode == 2, _out(proc)


# ══════════════════════════════════════════════════════════════════════
# --dry-run：只印计划，一个字节都不落
# ══════════════════════════════════════════════════════════════════════


def test_dry_run_prints_plan_and_writes_nothing(tmp_path):
    port = _free_port()
    proc = _run(tmp_path, "--dry-run", *_isolated_unit_args(tmp_path, port))
    out = _out(proc)
    assert proc.returncode == 0, out
    assert "[dry-run]" in out
    for stage in ("1/6", "2/6", "3/6", "4/6", "5/6", "6/6"):
        assert stage in out, out
    # 零落盘：HOME / FLUTE_HOME / 单元目录里都没有新东西
    assert not (tmp_path / "home" / ".shepherd-flute").exists()
    assert not (tmp_path / "units").exists()
    assert not (tmp_path / "app").exists()


# ══════════════════════════════════════════════════════════════════════
# doctor：只读、有 FAIL ⇒ 1、绝不打印令牌内容
# ══════════════════════════════════════════════════════════════════════


def test_doctor_on_empty_install_reports_fail_and_writes_nothing(tmp_path):
    port = _free_port()
    proc = _run(tmp_path, "doctor", *_isolated_unit_args(tmp_path, port, "flute-pytest-none"))
    out = _out(proc)
    assert proc.returncode == 1, out
    assert "[FAIL]" in out
    assert "结论: 有 FAIL ⇒ 退出码 1" in out
    assert not (tmp_path / "home" / ".shepherd-flute").exists()


def test_doctor_never_prints_admin_token_contents(tmp_path):
    """令牌只报「在不在 / 权限对不对」——内容一个字符都不许出现在输出里。"""
    app = tmp_path / "app"
    (app / ".venv" / "bin").mkdir(parents=True)
    (app / "server.py").write_text("# stub\n")
    (app / "db.py").write_text("# stub\n")
    os.symlink(sys.executable, app / ".venv" / "bin" / "python")
    secret = "admin_test-placeholder-token-do-not-print"
    token = app / ".admin_token"
    token.write_text(secret + "\n")
    token.chmod(0o600)
    data = tmp_path / "data"
    data.mkdir()

    port = _free_port()
    proc = _run(
        tmp_path, "doctor",
        "--dir", str(app), "--data-dir", str(data),
        "--unit-dir", str(tmp_path / "units"), "--unit-name", "flute-pytest-none",
        "--port", str(port),
    )
    out = _out(proc)
    assert secret not in out, "doctor 泄漏了 .admin_token 内容"
    assert "[OK]   管理令牌" in out, out
    assert "0600" in out, out


# ══════════════════════════════════════════════════════════════════════
# 引导件：参数与退出码透传（stub 仓真 clone、真执行）
# ══════════════════════════════════════════════════════════════════════


def test_bootstrap_forwards_args_and_its_own_repo_url(tmp_path):
    repo = _make_stub_repo(tmp_path, rc=0)
    proc = _run_bootstrap(
        tmp_path, "--host", "203.0.113.9", "--no-enable",
        extra_env={"FLUTE_REPO_URL": str(repo)},
    )
    out = _out(proc)
    assert proc.returncode == 0, out
    assert f"STUB-ARGS: --repo-url {repo} --host 203.0.113.9 --no-enable" in out, out


@pytest.mark.parametrize("rc", [1, 2])
def test_bootstrap_passes_through_installer_exit_code(tmp_path, rc):
    repo = _make_stub_repo(tmp_path, rc=rc)
    proc = _run_bootstrap(tmp_path, extra_env={"FLUTE_REPO_URL": str(repo)})
    assert proc.returncode == rc, _out(proc)


def test_bootstrap_clone_failure_is_exit_1_with_retry_hint(tmp_path):
    proc = _run_bootstrap(
        tmp_path, extra_env={"FLUTE_REPO_URL": str(tmp_path / "no-such-repo.git")}
    )
    out = _out(proc)
    assert proc.returncode == 1, out
    assert "取仓库失败" in out
    assert "curl -fsSL" in out, "没给出可重试的命令"


def test_bootstrap_does_not_contain_install_logic(tmp_path):
    """零逻辑判据：引导件里不许出现依赖安装 / 单元渲染的实现细节（单一真源在仓内）。"""
    body = BOOTSTRAP_SH.read_text()
    for leak in ("uv pip install", "systemctl --user enable", "requirements.txt", "render_unit"):
        assert leak not in body, f"引导件混入了安装逻辑: {leak}"


# ══════════════════════════════════════════════════════════════════════
# 落盘级（E2E）：真装一遍 → 幂等 → 卸载
# ══════════════════════════════════════════════════════════════════════


@e2e_only
def test_e2e_install_is_idempotent_and_uninstall_reverts(tmp_path):
    """真装一遍（含自取 uv/Python、装依赖、起用户级单元）→ 幂等重跑 → 卸载回退。

    无用户级 systemd 的环境（多数 CI）上，安装器按「降级」走：单元照落盘、不启动、
    静态面仍全绿 —— 用例对两种形态都给判据，但**不假造成「服务起来了」**。
    """
    if shutil.which("git") is None:
        pytest.skip("需要 git")

    systemd = _have_user_systemd()
    # 真起服务时单元必须落在 systemd 搜得到的目录（唯一单元名 + 收尾卸载 ⇒ 不污染）
    unit_dir = (Path(os.environ["HOME"]) / ".config" / "systemd" / "user") if systemd \
        else (tmp_path / "units")
    unit = f"flute-e2e-test-{os.getpid()}"
    http_port, ws_port = _free_port_pair()
    app = tmp_path / "app"
    data = tmp_path / "data"
    args = [
        "--dir", str(app), "--data-dir", str(data),
        "--unit-dir", str(unit_dir), "--unit-name", unit,
        "--port", str(http_port), "--ws-port", str(ws_port), "--yes",
    ]
    unit_file = Path(unit_dir) / f"{unit}.service"

    try:
        proc = _run(tmp_path, *args, timeout=1800)
        assert proc.returncode == 0, _out(proc)
        assert unit_file.is_file(), "单元没落盘"
        first = unit_file.read_text()
        assert "WantedBy=default.target" in first
        assert (app / "server.py").is_file()

        # 跑两次结果一致：同参数重跑 ⇒ 单元不被重写、解释器复用、退出码不变
        again = _run(tmp_path, *args, timeout=1800)
        assert again.returncode == 0, _out(again)
        assert "复用既有检出" in _out(again)
        assert "不重写" in _out(again)
        assert unit_file.read_text() == first

        if systemd:
            # 运行态：端口通 + API 200 + doctor 全绿（doctor 必须用与安装同一组落点参数）
            doc = _run(tmp_path, "doctor", *args, timeout=300)
            assert doc.returncode == 0, _out(doc)
            assert "API 探活" in _out(doc)
            assert (app / ".admin_token").is_file()
        else:
            assert "无用户级 systemd" in _out(proc)
    finally:
        if systemd:
            subprocess.run(
                ["systemctl", "--user", "disable", "--now", f"{unit}.service"],
                capture_output=True, check=False,
            )
        unit_file.unlink(missing_ok=True)

    # 卸载：停服务 + 删单元 + 数据默认保留
    unin = _run(
        tmp_path, "--uninstall", "--yes",
        "--dir", str(app), "--data-dir", str(data),
        "--unit-dir", str(unit_dir), "--unit-name", unit,
        timeout=300,
    )
    out = _out(unin)
    assert unin.returncode == 0, out
    assert not unit_file.exists(), "卸载后单元文件还在"
    assert data.is_dir(), "默认卸载不该删数据"
    if systemd:
        state = subprocess.run(
            ["systemctl", "--user", "is-active", f"{unit}.service"],
            capture_output=True, text=True, check=False,
        ).stdout.strip()
        assert state != "active", f"卸载后服务仍在跑: {state}"
