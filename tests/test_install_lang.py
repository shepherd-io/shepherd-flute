"""Installer language selection: help, validation, and a real dry-run."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"
CJK = re.compile(r"[\u4e00-\u9fff]")


def _run(*args: str, env: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", str(INSTALL_SH), *args],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, **(env or {})},
        timeout=60,
    )


def test_default_language_is_english_when_no_signal(tmp_path):
    """No flag, no env, no interactive answer ⇒ English (not Chinese, not an error)."""
    env = {**os.environ}
    env.pop("FLUTE_INSTALL_LANG", None)
    proc = subprocess.run(
        ["bash", str(INSTALL_SH), "--help"],
        capture_output=True,
        text=True,
        check=False,
        env=env,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    assert "one-command installer" in proc.stdout
    assert "一键安装" not in proc.stdout


def test_english_help_uses_english():
    proc = _run("--lang", "en", "--help")
    assert proc.returncode == 0, proc.stderr
    assert "one-command installer" in proc.stdout
    assert "一键安装" not in proc.stdout
    assert "Installation complete" not in proc.stdout


def test_chinese_help_keeps_chinese():
    proc = _run("--lang", "zh", "--help")
    assert proc.returncode == 0, proc.stderr
    assert "一键安装" in proc.stdout


def test_environment_can_select_english():
    proc = _run("--help", env={"FLUTE_INSTALL_LANG": "en"})
    assert proc.returncode == 0, proc.stderr
    assert "one-command installer" in proc.stdout


def test_invalid_language_exits_before_doing_anything(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = _run(
        "--lang",
        "fr",
        "--dry-run",
        env={
            "HOME": str(home),
            "FLUTE_HOME": str(home / ".shepherd-flute"),
            "FLUTE_INSTALL_LANG": "",
        },
    )
    assert proc.returncode == 2
    assert "Invalid --lang" in proc.stderr
    assert not (home / ".shepherd-flute").exists()


def test_empty_language_is_rejected():
    proc = _run("--lang=", "--help")
    assert proc.returncode == 2
    assert "Invalid --lang value: (empty)" in proc.stderr


def test_missing_language_value_is_rejected():
    """`--lang` 后面没有值 ⇒ 用法错误，不能原地打转。"""
    proc = _run("--lang")
    assert proc.returncode == 2
    assert "Invalid --lang value: (missing)" in proc.stderr


def test_english_dry_run_has_no_chinese_user_output(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = _run(
        "--lang",
        "en",
        "--dry-run",
        "--repo-url",
        f"file://{REPO_ROOT}",
        "--unit-dir",
        str(home / "units"),
        env={
            "HOME": str(home),
            "FLUTE_HOME": str(home / ".shepherd-flute"),
            "SHEPHERD_HOME": str(home / ".shepherd"),
            "FLUTE_INSTALL_LANG": "",
        },
    )
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output
    assert "Flute Post installer" in output
    assert not CJK.search(output), output


def test_english_doctor_has_no_chinese_user_output(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = _run(
        "--lang",
        "en",
        "doctor",
        env={
            "HOME": str(home),
            "FLUTE_HOME": str(home / ".shepherd-flute"),
            "FLUTE_INSTALL_LANG": "",
        },
    )
    output = proc.stdout + proc.stderr
    assert proc.returncode == 1, output
    assert "Flute doctor" in output
    assert "Summary:" in output
    assert not CJK.search(output), output
