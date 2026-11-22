"""适配器分发（`adapters/<name>/<version>/`）验收测试

分发承诺（本文件逐条断言）：
  1. `GET /adapters/index.json` → 200，形状 `{adapters:[{name,versions,latest}]}`，
     且**由磁盘清单现算**（仓库里不存在静态 index.json —— 两处真源 = 漏改一处）
  2. `GET /adapters/hermes/<ver>/<file>` 的内容 sha256 与 `manifest.json` 逐字相等
  3. 白名单外的一切名字（`../../server.py`、未登记文件、未发布版本）→ 404，且不吐源码
  4. `install.sh` 在临时 `HERMES_AGENT_HOME` 下能装通：6 个文件哈希正确、幂等、
     覆盖前先备份；**不重启任何服务**（输出只提示「重启网关后生效」）
  5. 清单与实际文件不符 ⇒ `install.sh` 退出 1，且目标目录一个文件都没落
  6. `adapter.py ADAPTER_VERSION` / `plugin.yaml version` / 版本目录名 / 清单版本 四处同源

判据为什么放在 HTTP 层：分发接口是**对端**消费的契约，只 import 内部函数证明不了
「对面真的拿得到、拿到的和清单一致」。
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
ADAPTERS_DIR = REPO_ROOT / "adapters"
NAME = "hermes"
VERSION = "1.4.0"
VERSION_DIR = ADAPTERS_DIR / NAME / VERSION
MANIFEST = json.loads((VERSION_DIR / "manifest.json").read_text(encoding="utf-8"))
EXPECTED_FILES = sorted(MANIFEST["files"])

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import adapter_dist  # noqa: E402


# ══════════════════════════════════════════════════════════════════
#  HTTP 小工具（分发接口不在 /api/v1 下，`conftest.FluteClient` 只认 API 前缀）
# ══════════════════════════════════════════════════════════════════

def _get(base: str, path: str):
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(base + path, timeout=10) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", ""), exc.read()


def _raw_get(base: str, path: str):
    """原样发一行请求行 —— `urllib` 会把 `..` 规范化掉，穿透用例必须自己拼。

    返回 `(status, body)`：状态码从响应行取，够判读「有没有吐内容」。
    """
    host_port = base.replace("http://", "").rstrip("/")
    host, _, port = host_port.partition(":")
    with socket.create_connection((host, int(port)), timeout=10) as sock:
        request = f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
        sock.sendall(request.encode("latin-1"))
        chunks = []
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    raw = b"".join(chunks)
    head, _, body = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ")[1]) if head else 0
    return status, body


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ══════════════════════════════════════════════════════════════════
#  1 · 版本清单
# ══════════════════════════════════════════════════════════════════

def test_index_shape_and_latest(client):
    status, content_type, body = _get(client.base, "/adapters/index.json")
    assert status == 200
    assert content_type.startswith("application/json")
    payload = json.loads(body)
    assert set(payload) == {"adapters"}, payload
    entry = next(item for item in payload["adapters"] if item["name"] == NAME)
    assert entry["versions"] == sorted(entry["versions"], key=adapter_dist.version_key)
    assert entry["latest"] == entry["versions"][-1]
    assert VERSION in entry["versions"]
    # 清单里的每个版本都必须真的有目录 + 清单（清单不许比磁盘多）
    for version in entry["versions"]:
        assert (ADAPTERS_DIR / NAME / version / "manifest.json").is_file()


def test_index_is_generated_from_manifests_not_stored():
    """单一真源守卫：仓库里不得出现静态 `adapters/index.json`。"""
    assert not (ADAPTERS_DIR / "index.json").exists()
    assert adapter_dist.index()["adapters"] == [
        {"name": NAME, "versions": [VERSION], "latest": VERSION}
    ]


def test_manifest_carries_the_documented_fields():
    required = {
        "name", "version", "protocol_min", "protocol_max",
        "files", "install_target", "released_at", "notes",
    }
    assert required <= set(MANIFEST)
    assert MANIFEST["install_target"] == "$HERMES_AGENT_HOME/plugins/platforms/flute"
    assert MANIFEST["released_at"]
    assert MANIFEST["notes"]
    assert set(MANIFEST["files"]) == set(EXPECTED_FILES)
    for filename, digest in MANIFEST["files"].items():
        assert (VERSION_DIR / filename).is_file(), filename
        assert _sha256((VERSION_DIR / filename).read_bytes()) == digest, filename


# ══════════════════════════════════════════════════════════════════
#  2 · 下载与哈希
# ══════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("filename", EXPECTED_FILES)
def test_download_sha256_matches_manifest(client, filename):
    status, content_type, body = _get(client.base, f"/adapters/{NAME}/{VERSION}/{filename}")
    assert status == 200, filename
    assert content_type.startswith("text/plain"), (filename, content_type)
    assert _sha256(body) == MANIFEST["files"][filename], filename


def test_install_script_is_served(client):
    status, content_type, body = _get(client.base, f"/adapters/{NAME}/{VERSION}/install.sh")
    assert status == 200
    assert content_type.startswith("text/plain")
    script = body.decode("utf-8")
    assert "HERMES_AGENT_HOME" in script
    assert "重启网关后生效" in script
    # 脚本里不许写死端点 / 实例名（地址必须由调用方给）
    assert "127.0.0.1" not in script
    assert "localhost" not in script
    assert "systemctl" not in script


# ══════════════════════════════════════════════════════════════════
#  3 · 白名单（防穿越）
# ══════════════════════════════════════════════════════════════════

TRAVERSAL_PATHS = [
    # 原样发出去，不经 urllib 规范化
    f"/adapters/{NAME}/{VERSION}/../../server.py",
    f"/adapters/{NAME}/{VERSION}/..%2F..%2Fserver.py",
    f"/adapters/{NAME}/{VERSION}/../{VERSION}/../{VERSION}/adapter.py",
    "/adapters/../server.py",
    f"/adapters/{NAME}/../{NAME}/{VERSION}/adapter.py",
]


@pytest.mark.parametrize("path", TRAVERSAL_PATHS)
def test_traversal_is_refused(client, path):
    status, body = _raw_get(client.base, path)
    assert status in (403, 404), (path, status)
    # 关键：没有把源码吐出来
    assert b"class FluteHandler" not in body
    assert b"BUILTIN_CONTRACT_VERSION" not in body


@pytest.mark.parametrize(
    "path",
    [
        f"/adapters/{NAME}/{VERSION}/NOTES.md",      # 随目录存在但不登记 ⇒ 不对外
        f"/adapters/{NAME}/{VERSION}/nope.py",       # 不存在的文件
        f"/adapters/{NAME}/1.0.0/adapter.py",        # 未发布的版本
        "/adapters/unknown/1.0.0/adapter.py",        # 未知适配器
        f"/adapters/{NAME}/{VERSION}",               # 缺文件名
        f"/adapters/{NAME}/{VERSION}/extra/adapter.py",
        "/adapters/index.json/extra",
        "/adapters",
    ],
)
def test_unpublished_names_are_404(client, path):
    status, _, body = _get(client.base, path)
    assert status == 404, (path, status)
    assert b"class FluteHandler" not in body


def test_whitelist_is_manifest_driven_not_directory_driven(tmp_path):
    """白名单只认清单：同一目录里另外放一个文件，也不能被读出去。

    这条用例故意在**临时根目录**上跑 —— 结论不依赖仓库里恰好有哪些文件。
    """
    version_dir = tmp_path / "demo" / "9.9.9"
    version_dir.mkdir(parents=True)
    (version_dir / "adapter.py").write_bytes(b"payload\n")
    (version_dir / "secret.txt").write_bytes(b"do not serve me\n")
    (version_dir / "install.sh").write_bytes(b"#!/bin/sh\n")
    (version_dir / "manifest.json").write_text(json.dumps({
        "name": "demo",
        "version": "9.9.9",
        "protocol_min": "3.0.0",
        "protocol_max": "4.6.0",
        "files": {"adapter.py": _sha256(b"payload\n")},
        "install_target": "$HERMES_AGENT_HOME/plugins/platforms/flute",
        "released_at": "2026-11-22",
        "notes": "test fixture",
    }), encoding="utf-8")

    data, _ = adapter_dist.read_file("demo", "9.9.9", "adapter.py", root=tmp_path)
    assert data == b"payload\n"
    for forbidden in ("secret.txt", "../server.py", "..", "adapter.py/../../server.py"):
        with pytest.raises(adapter_dist.AdapterError):
            adapter_dist.read_file("demo", "9.9.9", forbidden, root=tmp_path)


def test_manifest_with_escaping_file_name_is_rejected(tmp_path):
    version_dir = tmp_path / "demo" / "9.9.9"
    version_dir.mkdir(parents=True)
    (version_dir / "manifest.json").write_text(json.dumps({
        "name": "demo", "version": "9.9.9",
        "protocol_min": "3.0.0", "protocol_max": "4.6.0",
        "files": {"../server.py": "0" * 64},
        "install_target": "$HERMES_AGENT_HOME/plugins/platforms/flute",
        "released_at": "2026-11-22", "notes": "bad fixture",
    }), encoding="utf-8")
    with pytest.raises(adapter_dist.AdapterManifestInvalid):
        adapter_dist.load_manifest("demo", "9.9.9", root=tmp_path)


def test_manifest_missing_field_is_rejected(tmp_path):
    version_dir = tmp_path / "demo" / "9.9.9"
    version_dir.mkdir(parents=True)
    (version_dir / "manifest.json").write_text(json.dumps({
        "name": "demo", "version": "9.9.9", "files": {"a.py": "0" * 64},
    }), encoding="utf-8")
    with pytest.raises(adapter_dist.AdapterManifestInvalid):
        adapter_dist.load_manifest("demo", "9.9.9", root=tmp_path)


# ══════════════════════════════════════════════════════════════════
#  4 · 版本四处同源（构建时校验）
# ══════════════════════════════════════════════════════════════════

def test_build_check_passes_on_published_version():
    result = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "build_adapter_manifest.py"), "--check"],
        cwd=REPO_ROOT, capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"{NAME}/{VERSION}" in result.stdout


def test_build_check_fails_when_plugin_yaml_version_drifts(tmp_path):
    """把 plugin.yaml 的版本改掉 ⇒ 校验必须失败（这是四处同源唯一的守门处）。"""
    version_dir = tmp_path / "hermes" / VERSION
    version_dir.mkdir(parents=True)
    for filename in EXPECTED_FILES:
        (version_dir / filename).write_bytes((VERSION_DIR / filename).read_bytes())
    (version_dir / "install.sh").write_bytes((VERSION_DIR / "install.sh").read_bytes())
    (version_dir / "manifest.json").write_bytes((VERSION_DIR / "manifest.json").read_bytes())
    yaml_path = version_dir / "plugin.yaml"
    yaml_path.write_text(
        yaml_path.read_text(encoding="utf-8").replace(f"version: {VERSION}", "version: 0.0.1", 1),
        encoding="utf-8",
    )
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import build_adapter_manifest  # noqa: E402

    problems = build_adapter_manifest.check_versions(NAME, VERSION, version_dir)
    assert problems, "plugin.yaml 版本漂移未被发现"
    assert any("plugin.yaml" in line for line in problems)


# ══════════════════════════════════════════════════════════════════
#  5 · install.sh：装通 / 幂等 / 备份 / 不重启
# ══════════════════════════════════════════════════════════════════

def _run_install(base: str, agent_home: Path) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["HERMES_AGENT_HOME"] = str(agent_home)
    env.pop("TMPDIR", None)
    return subprocess.run(
        ["bash", str(VERSION_DIR / "install.sh"), base],
        cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=180,
    )


def _installed_hashes(target: Path) -> dict:
    return {path.name: _sha256(path.read_bytes()) for path in sorted(target.glob("*")) if path.is_file()}


def test_install_sh_installs_into_temp_home(client, tmp_path):
    agent_home = tmp_path / "agent-home"
    result = _run_install(client.base, agent_home)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "重启网关后生效" in result.stdout

    target = agent_home / "plugins" / "platforms" / "flute"
    assert _installed_hashes(target) == MANIFEST["files"]
    # 不重启任何服务（脚本里没有 systemctl / service 调用，输出也不假装重启了）
    assert "systemctl" not in (result.stdout + result.stderr)

    # 幂等：再装一遍不动文件、不产生新备份
    before = sorted(path.name for path in target.parent.glob("flute.bak.*"))
    again = _run_install(client.base, agent_home)
    assert again.returncode == 0, again.stdout + again.stderr
    assert "已是" in again.stdout
    assert sorted(path.name for path in target.parent.glob("flute.bak.*")) == before


def test_install_sh_backs_up_before_overwrite(client, tmp_path):
    agent_home = tmp_path / "agent-home"
    assert _run_install(client.base, agent_home).returncode == 0
    target = agent_home / "plugins" / "platforms" / "flute"
    edited = target / "tools.py"
    edited.write_text(edited.read_text(encoding="utf-8") + "\n# local edit\n", encoding="utf-8")

    result = _run_install(client.base, agent_home)
    assert result.returncode == 0, result.stdout + result.stderr
    backups = sorted(target.parent.glob("flute.bak.*"))
    assert backups, "覆盖前没有备份"
    assert b"local edit" in (backups[0] / "tools.py").read_bytes()
    assert _installed_hashes(target) == MANIFEST["files"]


# ══════════════════════════════════════════════════════════════════
#  6 · install.sh：哈希不符 ⇒ 退出 1 且目标目录零落盘
# ══════════════════════════════════════════════════════════════════

class _StubHandler(BaseHTTPRequestHandler):
    routes: dict = {}

    def do_GET(self):  # noqa: N802 - stdlib 接口
        body = self.routes.get(self.path)
        if body is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # 静音
        return


def _stub_base(routes: dict):
    handler = type("_Handler", (_StubHandler,), {"routes": routes})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def test_install_sh_rejects_tampered_file(tmp_path):
    prefix = f"/adapters/{NAME}/{VERSION}"
    routes = {f"{prefix}/manifest.json": (VERSION_DIR / "manifest.json").read_bytes()}
    for filename in EXPECTED_FILES:
        payload = (VERSION_DIR / filename).read_bytes()
        if filename == "adapter.py":
            payload += b"\n# tampered after release\n"      # 清单哈希对不上
        routes[f"{prefix}/{filename}"] = payload
    server, base = _stub_base(routes)
    try:
        agent_home = tmp_path / "agent-home"
        result = _run_install(base, agent_home)
    finally:
        server.shutdown()
        server.server_close()

    assert result.returncode == 1, result.stdout + result.stderr
    assert "哈希校验未通过" in (result.stdout + result.stderr)
    # 目标目录一个文件都没落（校验全部通过之前不碰目标）
    assert not (agent_home / "plugins" / "platforms" / "flute").exists()


def test_install_sh_requires_base(tmp_path):
    env = {k: v for k, v in os.environ.items() if k not in ("FLUTE_BASE", "HERMES_AGENT_HOME")}
    result = subprocess.run(
        ["bash", str(VERSION_DIR / "install.sh")],
        cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 2
    assert "缺少牧笛服务地址" in result.stderr
