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
  7. 隔离纪律：调 `install.sh` 的用例一律把 `HERMES_AGENT_HOME` / `HOME` 指进 `tmp_path`；
     另有 autouse 护栏 —— 任何用例跑完，真机 `plugins/platforms/flute*` 的逐文件哈希
     不得变化（历史事故：一条用例没隔离，跑测试时把 1.4.0 真装进了 `$HERMES_AGENT_HOME`）
  8. 测的版本 = 磁盘上最新的已发布版本（版本发现与 `scripts/build_adapter_manifest.py` 同源）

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

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import adapter_dist  # noqa: E402  （版本发现与 scripts/build_adapter_manifest.py 同一份实现）

#: 磁盘上已发布的版本（升序）→ `[-1]` 即最新版本。**不硬编码版本号**：
#: `scripts/build_adapter_manifest.py --check` 的版本发现走的就是
#: `adapter_dist.list_versions`，这里同源取最新，否则发新版本时本文件会继续
#: 测上一个版本（曾硬编码 `1.4.0`，于是 1.5.0/1.6.0 发出去后它还在验旧包）。
VERSIONS = adapter_dist.list_versions(NAME)
assert VERSIONS, f"adapters/{NAME} 下没有任何已发布版本（缺 manifest.json？）"
VERSION = VERSIONS[-1]
VERSION_DIR = ADAPTERS_DIR / NAME / VERSION
MANIFEST = json.loads((VERSION_DIR / "manifest.json").read_text(encoding="utf-8"))
EXPECTED_FILES = sorted(MANIFEST["files"])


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


def _expected_index_from_disk() -> dict:
    """期望的 `index.json` 响应体 —— 由**磁盘上的清单目录**现算。

    刻意不复用 `adapter_dist.index()`：期望值若也来自被测实现，这条用例就只是在
    自证「自己等于自己」。这里按目录 + `manifest.json` 是否存在独立数一遍。
    """
    adapters = []
    for adapter_dir in sorted(p for p in ADAPTERS_DIR.iterdir() if p.is_dir()):
        versions = sorted(
            (
                child.name
                for child in adapter_dir.iterdir()
                if child.is_dir() and (child / "manifest.json").is_file()
            ),
            key=adapter_dist.version_key,
        )
        if versions:
            adapters.append(
                {"name": adapter_dir.name, "versions": versions, "latest": versions[-1]}
            )
    return {"adapters": adapters}


def test_index_is_generated_from_manifests_not_stored():
    """单一真源守卫：仓库里不得出现静态 `adapters/index.json`。"""
    assert not (ADAPTERS_DIR / "index.json").exists()
    expected = _expected_index_from_disk()
    assert expected["adapters"], "adapters/ 下没有任何已发布版本，期望值无从谈起"
    assert adapter_dist.index() == expected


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

class InstallSandbox:
    """一次 `install.sh` 现场：落点、假 HOME、备份根全在 `tmp_path` 里。

    落点由 `HERMES_AGENT_HOME` 决定，备份根由 `HOME`（或 `FLUTE_BACKUP_ROOT`）决定 ——
    两个都必须指进 tmp，少一个就会装进 / 备份进真机。历史事故正是这么发生的：本文件曾有一条
    用例既没设 `HERMES_AGENT_HOME` 也没设 `HOME`，跑测试时把 1.4.0 真装进了
    `$HERMES_AGENT_HOME/plugins/platforms/flute`，还在扫描树里留下 `flute.bak.<ts>`。

    `FLUTE_BACKUP_ROOT` 故意**不设**：走 install.sh 的默认值
    `${FLUTE_BACKUP_ROOT:-$HOME/.hermes/plugin-backups/flute}` —— 与真机默认现场同一条
    路径表达式，只是 `$HOME` 换成了假 home（见 `tests/test_adapter_install_backup.py` 的
    `Sandbox`，两边口径一致）。
    """

    def __init__(self, root: Path):
        self.root = root
        self.agent_home = root / "hermes-agent"
        self.home = root / "fake-home"
        self.home.mkdir(parents=True, exist_ok=True)
        self.target = self.agent_home / "plugins" / "platforms" / "flute"
        self.platforms = self.target.parent
        self.backup_root = self.home / ".hermes" / "plugin-backups" / "flute"

    def run(self, base: str | None = None, script: Path | None = None) -> subprocess.CompletedProcess:
        """跑 `install.sh`；`base=None` ⇒ 不给 BASE（本地模式 / 用法错误两条分支）。

        调用方拿不到「默认落点」：环境变量在这里一次性钉死，外面的 shell 无从影响。
        """
        env = dict(os.environ)
        env["HERMES_AGENT_HOME"] = str(self.agent_home)
        env["HOME"] = str(self.home)
        env.pop("FLUTE_BACKUP_ROOT", None)   # 备份走脚本默认值，默认值同样落在假 home 里
        env.pop("FLUTE_BASE", None)          # BASE 只经 argv 给，避免外层环境偷偷兜底
        env.pop("TMPDIR", None)
        command = ["bash", str(script or (VERSION_DIR / "install.sh"))]
        if base is not None:
            command.append(base)
        return subprocess.run(
            command, cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=180,
        )

    def scan_tree_entries(self) -> list:
        """插件扫描树里的条目（Hermes 按目录递归收 `plugin.yaml`）。"""
        return sorted(path.name for path in self.platforms.iterdir()) if self.platforms.is_dir() else []

    def backups(self) -> list:
        return sorted(path.name for path in self.backup_root.iterdir()) if self.backup_root.is_dir() else []


def _installed_hashes(target: Path) -> dict:
    return {path.name: _sha256(path.read_bytes()) for path in sorted(target.glob("*")) if path.is_file()}


def test_install_sh_installs_into_temp_home(client, tmp_path):
    box = InstallSandbox(tmp_path)
    result = box.run(client.base)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "重启网关后生效" in result.stdout

    assert _installed_hashes(box.target) == MANIFEST["files"]
    # 不重启任何服务（脚本里没有 systemctl / service 调用，输出也不假装重启了）
    assert "systemctl" not in (result.stdout + result.stderr)
    # 扫描树里只有正式目录；备份（首次安装时不该有）不在扫描树里
    assert box.scan_tree_entries() == ["flute"], box.scan_tree_entries()
    assert box.backups() == [], box.backups()

    # 幂等：再装一遍不动文件、不产生新备份
    before = box.backups()
    again = box.run(client.base)
    assert again.returncode == 0, again.stdout + again.stderr
    assert "已是" in again.stdout
    assert box.backups() == before, box.backups()
    assert box.scan_tree_entries() == ["flute"], box.scan_tree_entries()


def test_install_sh_backs_up_before_overwrite(client, tmp_path):
    box = InstallSandbox(tmp_path)
    assert box.run(client.base).returncode == 0
    edited = box.target / "tools.py"
    edited.write_text(edited.read_text(encoding="utf-8") + "\n# local edit\n", encoding="utf-8")

    result = box.run(client.base)
    assert result.returncode == 0, result.stdout + result.stderr
    backups = box.backups()
    assert backups, "覆盖前没有备份"
    assert b"local edit" in (box.backup_root / backups[0] / "tools.py").read_bytes()
    assert _installed_hashes(box.target) == MANIFEST["files"]
    # 备份落在扫描树之外：`flute.bak.*` 一个都不许出现（否则 Hermes 会加载旧代码）
    assert box.scan_tree_entries() == ["flute"], box.scan_tree_entries()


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
        box = InstallSandbox(tmp_path)
        result = box.run(base)
    finally:
        server.shutdown()
        server.server_close()

    assert result.returncode == 1, result.stdout + result.stderr
    assert "哈希校验未通过" in (result.stdout + result.stderr)
    # 目标目录一个文件都没落（校验全部通过之前不碰目标）
    assert not box.target.exists()


def test_install_sh_requires_base_when_local_mode_is_unavailable(tmp_path):
    """契约：既没给 BASE、脚本目录也没有 `manifest.json` ⇒ 用法错误，退出 2。

    这条用例原来断言「不给 BASE 就一定退出 2」，而那是**错的**：自 1.4.0 起
    `install.sh` 就支持本地模式（`$SCRIPT_DIR/manifest.json` 存在时 BASE 可省），
    所以它实际会一路装下去 —— 当时正是它把 1.4.0 真装进了 `$HERMES_AGENT_HOME`，
    并且永远不会返回 2（断言恒不成立）。现在把脚本单独拷进一个没有清单的目录，
    让「本地模式不可用」成为前提，才是这条契约真正成立的场合。
    """
    box = InstallSandbox(tmp_path)
    lonely = box.root / "no-manifest"
    lonely.mkdir()
    script = lonely / "install.sh"
    script.write_bytes((VERSION_DIR / "install.sh").read_bytes())

    result = box.run(script=script)

    assert result.returncode == 2, result.stdout + result.stderr
    assert "缺少牧笛服务地址" in result.stderr
    # 用法错误 ⇒ 一个字节都没落盘
    assert not box.target.exists(), box.target


def test_install_sh_local_mode_needs_no_base(tmp_path):
    """反向契约（现在才是真的）：脚本目录有 `manifest.json` ⇒ BASE 可省，离线装通。

    这一条把上面那条用例的「前提」钉死 —— 本地模式是**有意的**行为，不是漏判，
    所以「不给 BASE 就该报错」不能再当成通用断言。
    """
    box = InstallSandbox(tmp_path)
    assert (VERSION_DIR / "manifest.json").is_file()

    result = box.run()                       # 不给 BASE

    assert result.returncode == 0, result.stdout + result.stderr
    assert "本地模式" in result.stdout, result.stdout
    assert _installed_hashes(box.target) == MANIFEST["files"]
    assert box.scan_tree_entries() == ["flute"], box.scan_tree_entries()


# ══════════════════════════════════════════════════════════════════
#  7 · 护栏：跑完任何用例，真机 `plugins/platforms` 下的 flute* 都不许变
# ══════════════════════════════════════════════════════════════════

def _live_agent_home() -> Path:
    """真机的 `$HERMES_AGENT_HOME`（与 install.sh 同一条取值表达式）。"""
    return Path(os.environ.get("HERMES_AGENT_HOME") or (Path.home() / ".hermes" / "hermes-agent"))


def _plugin_tree_snapshot(agent_home: Path | None = None) -> dict:
    """`plugins/platforms/flute*` 的逐文件哈希快照（跳过 `__pycache__`）。

    为什么不能只比「目录名集合」：真实事故的形态是**覆盖同一个 `flute` 目录里的文件**
    （1.4.0 装到 1.6.0 的位置），目录名一个都没多、也没少 —— 只比名字会全程绿灯。
    所以快照必须带到文件内容（sha256）+ 文件集合。
    """
    platforms = (agent_home or _live_agent_home()) / "plugins" / "platforms"
    snapshot: dict = {}
    if not platforms.is_dir():
        return snapshot
    for entry in sorted(platforms.glob("flute*")):
        if not entry.is_dir():
            continue
        files = {}
        for path in sorted(entry.rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                files[str(path.relative_to(entry))] = _sha256(path.read_bytes())
        snapshot[entry.name] = files
    return snapshot


def _plugin_tree_diff(before: dict, after: dict) -> str:
    """快照差异的可读描述（护栏失败时直接告诉人「谁动了什么」）。"""
    lines = []
    for name in sorted(set(before) - set(after)):
        lines.append(f"  - 消失: {name}")
    for name in sorted(set(after) - set(before)):
        lines.append(f"  + 新增: {name}")
    for name in sorted(set(before) & set(after)):
        old, new = before[name], after[name]
        for filename in sorted(set(new) - set(old)):
            lines.append(f"  + {name}/{filename}")
        for filename in sorted(set(old) - set(new)):
            lines.append(f"  - {name}/{filename}")
        for filename in sorted(set(old) & set(new)):
            if old[filename] != new[filename]:
                lines.append(f"  ~ {name}/{filename}（内容被改）")
    return "\n".join(lines) or "  （无差异）"


@pytest.fixture(autouse=True)
def _live_plugin_tree_untouched():
    """任何用例跑完，真机适配器副本都不许被改动 —— 跑前快照、跑后比对，变了就红。

    这是本文件唯一「跨用例」的判据：单个用例可以忘记隔离环境变量（历史事故就是这么
    发生的），但只要它真的把东西装进了真机，就在**它自己**身上报错，而不是等到
    网关加载了旧代码才由人发现。
    """
    before = _plugin_tree_snapshot()
    yield
    after = _plugin_tree_snapshot()
    assert after == before, (
        "真机 plugins/platforms 下的 flute* 被改动了（有用例没隔离 "
        "HERMES_AGENT_HOME / HOME？）\n" + _plugin_tree_diff(before, after)
    )


def test_plugin_tree_guard_detects_an_unisolated_install(tmp_path):
    """自证护栏有效：在 tmp 里演练一次「不隔离的安装」，必须被认出来。

    形态照抄历史事故两件套：
      ① 同名 `flute` 目录里的文件被旧版本覆盖（目录名集合不变）；
      ② 扫描树里多出一个 `flute.bak.<ts>`（last-writer-wins 的入口）。
    两者都要让快照变化 —— 否则护栏是块贴在墙上的告示，不是闸门。
    """
    fake_agent_home = tmp_path / "hermes-agent"
    target = fake_agent_home / "plugins" / "platforms" / "flute"
    target.mkdir(parents=True)
    # 版本号故意用不存在的 9.9.9 / 1.0.0 —— 这条用例不该跟着真实发布版本走
    (target / "plugin.yaml").write_text("name: flute-platform\nversion: 9.9.9\n", encoding="utf-8")
    (target / "adapter.py").write_text("# NEW code\n", encoding="utf-8")
    clean = _plugin_tree_snapshot(fake_agent_home)
    assert clean, "前置现场不成立：空快照说明护栏根本看不见这个目录"
    assert _plugin_tree_snapshot(fake_agent_home) == clean

    # ① 覆盖同一目录里的文件（目录名集合一点没变）
    (target / "plugin.yaml").write_text("name: flute-platform\nversion: 1.0.0\n", encoding="utf-8")
    overwritten = _plugin_tree_snapshot(fake_agent_home)
    assert overwritten != clean, "同名目录被覆盖却没被认出（护栏只比了目录名？）"
    assert "plugin.yaml" in _plugin_tree_diff(clean, overwritten)
    assert sorted(overwritten) == sorted(clean), "这一形态的目录名集合应当不变"

    # ② 扫描树里多出一个 .bak（会被 Hermes 当成第二个 flute 平台）
    stale = fake_agent_home / "plugins" / "platforms" / "flute.bak.20261124090531"
    stale.mkdir()
    (stale / "plugin.yaml").write_text("name: flute-platform\nversion: 1.0.0\n", encoding="utf-8")
    with_backup = _plugin_tree_snapshot(fake_agent_home)
    assert with_backup != overwritten, "扫描树里新增 .bak 却没被认出"
    assert "flute.bak.20261124090531" in _plugin_tree_diff(overwritten, with_backup)


