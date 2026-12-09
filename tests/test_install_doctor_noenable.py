"""doctor · `--no-enable` 下的管理令牌判据（定向验收）

背景（假红）
    ``--no-enable`` 只落单元、不启动服务，而 ``.admin_token`` 由**服务端首次启动**生成
    ⇒ 这一轮它必然缺席。旧判据只看「单元名 active 与否」就报 ``[FAIL] 管理令牌 — 服务在跑
    却缺 …`` —— 同一段输出里紧接着一行 ``[skip] 运行态检查（本次未启动服务：--no-enable…）``，
    自相矛盾，还让一次**成功**的安装以 exit 1 收场。

修法（判据分层）
    缺席只在「运行态检查**确实执行了** 且 本单元 active」时才算 FAIL；
    ``DOCTOR_LIVE=0``（本轮不跑运行态检查）⇒ ``[skip]``；跑了但服务没起 ⇒ ``[WARN]``。

分层（与仓内其他 install 用例同口径）
    默认（任意 CI）：从 ``install.sh`` 取出 ``check_token()`` 与三个 ``doctor_*`` 打印器
    **真跑**，``unit_is_active`` 用桩注入状态 ⇒ 判据落在「谁被判成 FAIL」。
    落盘级（``FLUTE_INSTALL_E2E=1``）：``--no-enable`` 真装一遍 ⇒ exit 0 且全文无 ``[FAIL]``。
"""

from __future__ import annotations

import os
import re
import socket
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"

#: 落盘级（真装：解释器 + websockets）用例要网络或本地包 ⇒ 默认不跑
E2E = bool(os.environ.get("FLUTE_INSTALL_E2E"))


# ══════════════════════════════════════════════════════════════════════
# 取函数 · extract（判据对象 = 安装器里**同一份**实现）
# ══════════════════════════════════════════════════════════════════════


def _extract_function(src: str, name: str) -> str:
    lines = src.splitlines()
    start = next(
        (i for i, line in enumerate(lines) if re.match(rf"^{re.escape(name)}\(\)\s*\{{", line)),
        None,
    )
    assert start is not None, f"install.sh 里找不到函数 {name}（判据失去对象）"
    body = [lines[start]]
    if lines[start].rstrip().endswith("}"):        # 单行函数（doctor_ok 就是）
        return "\n".join(body)
    for line in lines[start + 1:]:
        body.append(line)
        if line.rstrip() == "}":
            return "\n".join(body)
    raise AssertionError(f"函数 {name} 未闭合（取函数失败）")


_SRC = INSTALL_SH.read_text(encoding="utf-8")
DOCTOR_PRINTERS = "\n".join(
    _extract_function(_SRC, n) for n in ("doctor_ok", "doctor_warn", "doctor_fail")
)
CHECK_TOKEN = _extract_function(_SRC, "check_token")


def _run_check_token(app_dir: Path, *, live: int, unit_active: int) -> dict:
    """真跑 ``check_token()``，返回 ``{out, fails, warns}``。

    ``unit_is_active`` 是**注入的外部状态**（本用例只判「服务在跑 / 没跑」两态的判据），
    其余（令牌缺席 / 在位 / 权限）全部由安装器自己的实现判定。
    """
    script = "\n".join(
        [
            "set -uo pipefail",
            "INSTALL_LANG=zh",
            f"APP_DIR={str(app_dir)!r}",
            "UNIT_NAME=flute-pytest-token",
            "DOCTOR_FAILS=0",
            "DOCTOR_WARNS=0",
            f"DOCTOR_LIVE={live}",
            f"UNIT_ACTIVE={unit_active}",
            'unit_is_active() { [ "$UNIT_ACTIVE" -eq 1 ]; }',
            DOCTOR_PRINTERS,
            CHECK_TOKEN,
            "check_token",
            "printf 'FAILS=%s WARNS=%s\\n' \"$DOCTOR_FAILS\" \"$DOCTOR_WARNS\"",
        ]
    )
    proc = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, check=False, timeout=60,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    fails = re.search(r"FAILS=(\d+)", proc.stdout)
    warns = re.search(r"WARNS=(\d+)", proc.stdout)
    assert fails and warns, proc.stdout
    return {"out": proc.stdout, "fails": int(fails.group(1)), "warns": int(warns.group(1))}


# ══════════════════════════════════════════════════════════════════════
# ① 令牌缺席的三态判据
# ══════════════════════════════════════════════════════════════════════


def test_no_enable_does_not_fail_on_missing_token(tmp_path):
    """``--no-enable``（本轮不跑运行态检查）⇒ 缺席只 skip，不许 FAIL。

    这正是旧行为里那条假红：服务根本没启动，token 当然没有。
    """
    app = tmp_path / "app"
    app.mkdir()
    r = _run_check_token(app, live=0, unit_active=1)   # 单元名在跑（别的实例）也不许判 FAIL
    assert r["fails"] == 0, r["out"]
    assert r["warns"] == 0, r["out"]
    assert "[FAIL]" not in r["out"], r["out"]
    assert "[skip] 管理令牌" in r["out"], r["out"]
    assert "--no-enable" in r["out"], r["out"]


def test_live_and_active_still_fails_on_missing_token(tmp_path):
    """原判据不回归：运行态检查跑过 + 本单元 active + 缺令牌 ⇒ FAIL。"""
    app = tmp_path / "app"
    app.mkdir()
    r = _run_check_token(app, live=1, unit_active=1)
    assert r["fails"] == 1, r["out"]
    assert "[FAIL] 管理令牌" in r["out"], r["out"]
    assert "journalctl" in r["out"], r["out"]


def test_live_but_not_active_warns_on_missing_token(tmp_path):
    """服务没起过 ⇒ 派生现象（首启生成）⇒ WARN，不是 FAIL。"""
    app = tmp_path / "app"
    app.mkdir()
    r = _run_check_token(app, live=1, unit_active=0)
    assert r["fails"] == 0, r["out"]
    assert r["warns"] == 1, r["out"]
    assert "[WARN] 管理令牌" in r["out"], r["out"]


def test_token_present_is_ok_regardless_of_live(tmp_path):
    """令牌在位且 0600 ⇒ OK（且不打印内容）。"""
    app = tmp_path / "app"
    app.mkdir()
    token = app / ".admin_token"
    secret = "admin_test-placeholder-token-do-not-print"
    token.write_text(secret + "\n")
    token.chmod(0o600)
    for live in (0, 1):
        r = _run_check_token(app, live=live, unit_active=1)
        assert r["fails"] == 0, r["out"]
        assert r["warns"] == 0, r["out"]
        assert "[OK]   管理令牌" in r["out"], r["out"]
        assert "0600" in r["out"], r["out"]
        assert secret not in r["out"], "doctor 泄漏了 .admin_token 内容"


# ══════════════════════════════════════════════════════════════════════
# ② 落盘级：`--no-enable` 真装一遍 ⇒ 无 FAIL、exit 0
# ══════════════════════════════════════════════════════════════════════


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.skipif(not E2E, reason="落盘级要解释器 + websockets ⇒ 设 FLUTE_INSTALL_E2E=1 才跑")
def test_install_no_enable_ends_without_fail(tmp_path):
    """``--no-enable`` ⇒ 六阶段走完、doctor 无 FAIL、exit 0（管理令牌一项为 skip）。"""
    home = tmp_path / "home"
    home.mkdir()
    port = _free_port()
    env = {
        **os.environ,
        "HOME": str(home),
        "FLUTE_HOME": str(tmp_path / "flute"),
    }
    # 外层带来的「桩」开关不算：形态必须由用例决定
    for k in ("FLUTE_REPO_URL", "FLUTE_UV_URL", "FLUTE_UV_SHA256", "FLUTE_UV_MIRROR"):
        env.pop(k, None)
    # 复用解释器是合法输入（本机有此变量时省掉自取），但仍只在本用例目录里建 venv
    env.setdefault("FLUTE_PYTHON", os.environ.get("FLUTE_PYTHON", ""))
    if not env["FLUTE_PYTHON"]:
        env.pop("FLUTE_PYTHON", None)

    proc = subprocess.run(
        [
            "bash", str(INSTALL_SH),
            "--dir", str(tmp_path / "flute" / "app"),
            "--data-dir", str(tmp_path / "flute" / "data"),
            "--unit-dir", str(tmp_path / "units"),
            "--unit-name", "flute-pytest-noenable",
            "--port", str(port), "--ws-port", str(port + 1),
            "--no-enable",
        ],
        stdin=subprocess.DEVNULL, capture_output=True, text=True,
        check=False, env=env, cwd=str(tmp_path), timeout=900,
    )
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, out[-4000:]
    assert "[FAIL]" not in out, out[-4000:]
    token_line = next((ln for ln in out.splitlines() if "管理令牌" in ln), "")
    assert token_line.startswith(("[skip]", "[WARN]", "[OK]")), out[-4000:]
    assert "[skip] 运行态检查" in out, out[-4000:]
