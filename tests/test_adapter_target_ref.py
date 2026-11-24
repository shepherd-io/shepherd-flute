"""牧笛 Hermes 适配器 1.6.0 · 原生目标解析（parser → 路由同源）

为什么这组测试必须存在
    故障现场是「服务端目标在线、安装文件与清单一致，`flute_send(target='flute:alpha:agent-b')`
    却报 `Could not resolve`」。两个根因各自都能单独重现：

      ① 插件没注册 `parse_target_ref_fn` / `validate_target_ref_fn` ⇒ Hermes 只查
         `channel_directory.json`（连过网才有的快照）⇒ **冷启动进程必然失败**；
      ② `parse_target_ref_fn` 只解决「放行」，不解决「送对」：适配器的路由判据原本是
         `send()` 里的内联字符串判断，`channel:<名字>` 放行之后仍会被当成对端。

    所以本文件按「真注册 → 真解析 → 真路由 → 真发送」串起来断言，而不是只测一个字符串表：

      1. 注册面：假 ctx 抓 `register_platform` 实参，两个 hook 都在且可调用
         （防「改了文件但注册处没接线」）
      2. 语法表：14 例，含 `a:b:c` / `dm:` / `channel:` / 空串 ⇒ 必须 None
      3. 冷启动联调：目录解析打桩返回 None，用 **Hermes 真 `resolve_send_target`** 跑原生目标
         ⇒ 无 error；同一现场下**不注册 parser** 的对照组必须报 `Could not resolve`
         （把这次 bug 钉成回归测试）
      4. 显示名不回归：目录返回 `dm:...` 时 `flute:牧羊人` 仍解析成功（parser 不抢认裸名）
      5. 路由与解析同源：`parse → split_target` 全表，kind 与预期一致
      6. 发送路由实测：stub HTTP 端点记录 URI —— 对端目标命中 `/api/v1/messages/to`、
         频道目标命中 `/api/v1/channels/<id>/messages`，且 URI / 下游会话键里不出现
         `channel:` 前缀

依赖纪律
    · 语法表（第 2 组）直接按文件加载 `target_ref.py`：纯函数、零 Hermes 依赖，
      任何环境都能判。
    · 其余各组要 Hermes 本体（`gateway` / `tools`）—— 找不到就**明确跳过**并说明，
      绝不把「环境缺件」伪装成通过。
    · 被测代码一律从**分发源** `adapters/hermes/1.6.0/` 复制一份再 import：不写
      `__pycache__` 进仓库、也不碰本机已装副本（`$HERMES_AGENT_HOME/.../flute`）。
"""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import json
import os
import shutil
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
VERSION = "1.6.0"
VERSION_DIR = REPO_ROOT / "adapters" / "hermes" / VERSION


# ══════════════════════════════════════════════════════════════════════
# 语法表用的纯函数（零 Hermes 依赖）
# ══════════════════════════════════════════════════════════════════════

def _load_target_ref_module():
    """按文件加载 `target_ref.py`（纯函数、零 Hermes 依赖）。

    关掉字节码落盘：这份文件在**仓库里**，加载时写 `__pycache__` 会污染工作区
    （`git status` 里突然多出目录，评审时说不清是谁加的）。
    """
    spec = importlib.util.spec_from_file_location(
        "flute_target_ref_160", VERSION_DIR / "target_ref.py"
    )
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


target_ref = _load_target_ref_module()


def _hermes_agent_home():
    """Hermes 源码位置：显式环境变量优先，否则官方安装落点。"""
    candidate = Path(
        os.environ.get("HERMES_AGENT_HOME") or (Path.home() / ".hermes" / "hermes-agent")
    )
    return candidate if (candidate / "gateway" / "platform_registry.py").is_file() else None


HERMES_AGENT_HOME = _hermes_agent_home()
requires_hermes = pytest.mark.skipif(
    HERMES_AGENT_HOME is None,
    reason="找不到 Hermes 源码（gateway/platform_registry.py）⇒ 真解析 / 真发送不可判读，明确跳过",
)


@pytest.fixture(scope="session")
def flute_pkg(tmp_path_factory):
    """把 1.6.0 分发源复制成名为 `flute` 的包并 import（模拟插件被装进 Hermes 后加载）。"""
    if HERMES_AGENT_HOME is None:
        pytest.skip("找不到 Hermes 源码 ⇒ 插件包无法 import")
    root = tmp_path_factory.mktemp("flute-plugin")
    shutil.copytree(VERSION_DIR, root / "flute", ignore=shutil.ignore_patterns("__pycache__"))
    # 追加而非插到最前：仓库自己的模块（identity / db / files …）必须仍然优先被解析
    sys.path.append(str(HERMES_AGENT_HOME))
    sys.path.insert(0, str(root))
    module = importlib.import_module("flute")
    try:
        yield module
    finally:
        for name in [n for n in sys.modules if n == "flute" or n.startswith("flute.")]:
            sys.modules.pop(name, None)
        for entry in (str(HERMES_AGENT_HOME), str(root)):
            while entry in sys.path:
                sys.path.remove(entry)


@pytest.fixture
def hermes_env(monkeypatch):
    """暴露 Hermes 里与目标解析有关的三件套（注册表 / 目录 / 真解析函数）。"""
    if HERMES_AGENT_HOME is None:
        pytest.skip("找不到 Hermes 源码 ⇒ 真解析不可判读")
    registry_mod = importlib.import_module("gateway.platform_registry")
    directory_mod = importlib.import_module("gateway.channel_directory")
    targets_mod = importlib.import_module("tools.send_message_targets")
    return registry_mod, directory_mod, targets_mod


# ══════════════════════════════════════════════════════════════════════
# 1 · 注册面：两个 hook 必须真的被接线
# ══════════════════════════════════════════════════════════════════════

@requires_hermes
def test_register_platform_wires_both_target_hooks(flute_pkg):
    captured = {}

    class FakeCtx:
        def register_platform(self, **kwargs):
            captured.setdefault("platform", []).append(kwargs)

        def register_tool(self, **kwargs):
            captured.setdefault("tools", []).append(kwargs)

    flute_pkg.register(FakeCtx())

    assert len(captured["platform"]) == 1, "flute 平台只应注册一次"
    kwargs = captured["platform"][0]
    assert kwargs["name"] == "flute"
    # 防「改了 target_ref.py 但注册处没接线」—— 这正是根因 1 的形状
    assert "parse_target_ref_fn" in kwargs
    assert "validate_target_ref_fn" in kwargs
    assert callable(kwargs["parse_target_ref_fn"])
    assert callable(kwargs["validate_target_ref_fn"])
    # 注册的必须就是 target_ref 里那两个函数（单一真源，不是就地重写的一份）
    assert kwargs["parse_target_ref_fn"].__module__ == "flute.target_ref"
    assert kwargs["validate_target_ref_fn"].__module__ == "flute.target_ref"
    # 出站工具照样注册（1.6.0 不改工具面）
    assert [tool["name"] for tool in captured.get("tools", [])] == ["flute_send"]


# ══════════════════════════════════════════════════════════════════════
# 2 · 语法表：只认无歧义形状
# ══════════════════════════════════════════════════════════════════════

SYNTAX_TABLE = [
    # 对端：恰好一个冒号
    ("alpha:agent-b", ("alpha:agent-b", None)),
    ("hermes:agent-a", ("hermes:agent-a", None)),
    # DM 频道 id 原样透传（含话题后缀）
    ("dm:hermes:agent-a:alpha:agent-b", ("dm:hermes:agent-a:alpha:agent-b", None)),
    ("dm:a:b:conv-123", ("dm:a:b:conv-123", None)),
    # 显式频道：名字可以带冒号
    ("channel:bug-reports", ("channel:bug-reports", None)),
    ("channel:my:channel", ("channel:my:channel", None)),
    # 显式对端：id 里冒号数量不限
    ("agent:wa:custom:id", ("wa:custom:id", None)),
    ("peer:agent-b", ("peer:agent-b", None)),
    # 裸名不抢认（交目录：显示名 / 频道别名）
    ("bug-reports", None),
    ("牧羊人", None),
    # 歧义 / 空形状：不猜
    ("a:b:c", None),
    ("dm:", None),
    ("channel:", None),
    ("", None),
]


@pytest.mark.parametrize("ref,expected", SYNTAX_TABLE)
def test_parse_target_ref_syntax_table(ref, expected):
    assert target_ref.parse_target_ref(ref) == expected


@pytest.mark.parametrize(
    "ref,accepted",
    [
        ("alpha:agent-b", True),
        ("dm:a:b", True),
        ("channel:my:channel", True),
        ("", False),          # 空
        ("flute", False),     # home channel 用裸 target，不是 ref
        ("dm:", False),
        ("channel:", False),
        (" two words", False),  # 两端空白
        ("a\tb", False),        # 内部空白
    ],
)
def test_validate_target_ref_shapes(ref, accepted):
    verdict = target_ref.validate_target_ref(ref)
    if accepted:
        assert verdict is True, verdict
    else:
        assert isinstance(verdict, str) and verdict, verdict


def test_validate_target_ref_rejects_overlong_target():
    assert isinstance(target_ref.validate_target_ref("a" * 257), str)


# ══════════════════════════════════════════════════════════════════════
# 3 · 冷启动联调：真 resolve_send_target（目录为空）+ 对照组的原始 bug
# ══════════════════════════════════════════════════════════════════════

def _entry(registry_mod, *, with_hooks, parse=None, validate=None):
    kwargs = dict(
        name="flute",
        label="牧笛",
        adapter_factory=lambda cfg: None,
        check_fn=lambda: True,
        source="plugin",
        plugin_name="platforms/flute",
    )
    if with_hooks:
        kwargs["parse_target_ref_fn"] = parse or target_ref.parse_target_ref
        kwargs["validate_target_ref_fn"] = validate or target_ref.validate_target_ref
    return registry_mod.PlatformEntry(**kwargs)


COLD_START_CASES = [
    ("alpha:agent-b", "alpha:agent-b"),
    ("dm:hermes:agent-a:alpha:agent-b", "dm:hermes:agent-a:alpha:agent-b"),
    ("channel:bug-reports", "channel:bug-reports"),
    ("channel:my:channel", "channel:my:channel"),
    ("agent:hermes:agent-a", "hermes:agent-a"),
]


@requires_hermes
def test_cold_start_native_targets_resolve_without_directory(hermes_env, monkeypatch):
    """目录快照为空（= cron / kanban worker / 刚装完没连过网）时，原生目标必须解析成功。"""
    registry_mod, directory_mod, targets_mod = hermes_env
    monkeypatch.setattr(directory_mod, "resolve_channel_name", lambda platform, name: None)
    monkeypatch.setitem(
        registry_mod.platform_registry._entries, "flute", _entry(registry_mod, with_hooks=True)
    )
    for ref, expected_chat_id in COLD_START_CASES:
        chat_id, thread_id, error = targets_mod.resolve_send_target("flute", ref)
        assert error is None, f"{ref} 冷启动仍报错: {error}"
        assert chat_id == expected_chat_id, (ref, chat_id)
        assert thread_id is None


@requires_hermes
def test_the_reported_bug_reproduces_without_a_parser(hermes_env, monkeypatch):
    """对照组：同一现场、不注册 parser ⇒ 必须复现报告里的 `Could not resolve`。

    这条把本次故障钉成回归测试：谁把两个 hook 摘掉，这里立刻变红。
    """
    registry_mod, directory_mod, targets_mod = hermes_env
    monkeypatch.setattr(directory_mod, "resolve_channel_name", lambda platform, name: None)
    monkeypatch.setitem(
        registry_mod.platform_registry._entries, "flute", _entry(registry_mod, with_hooks=False)
    )
    chat_id, thread_id, error = targets_mod.resolve_send_target("flute", "alpha:agent-b")
    assert chat_id is None and thread_id is None
    assert "Could not resolve" in (error or "")
    assert "alpha:agent-b" in (error or "")


@requires_hermes
def test_bare_name_still_errors_on_cold_start_but_says_why(hermes_env, monkeypatch):
    """裸名不抢认：目录空时仍然报错，但报错要能被读懂（不是静默换目的地）。"""
    registry_mod, directory_mod, targets_mod = hermes_env
    monkeypatch.setattr(directory_mod, "resolve_channel_name", lambda platform, name: None)
    monkeypatch.setitem(
        registry_mod.platform_registry._entries, "flute", _entry(registry_mod, with_hooks=True)
    )
    chat_id, _, error = targets_mod.resolve_send_target("flute", "bug-reports")
    assert chat_id is None
    assert "Could not resolve" in (error or "")


# ══════════════════════════════════════════════════════════════════════
# 4 · 显示名不回归：parser 不得抢走目录解析
# ══════════════════════════════════════════════════════════════════════

@requires_hermes
def test_display_name_resolution_still_works_with_parser_registered(hermes_env, monkeypatch):
    """`flute:牧羊人` 走目录 → 对方 DM 频道。parser 抢认裸名就会打断这条既有能力。"""
    registry_mod, directory_mod, targets_mod = hermes_env
    dm_id = "dm:hermes:agent-a:alpha:agent-b"

    def fake_directory(platform, name):
        return dm_id if name == "牧羊人" else None

    monkeypatch.setattr(directory_mod, "resolve_channel_name", fake_directory)
    monkeypatch.setitem(
        registry_mod.platform_registry._entries, "flute", _entry(registry_mod, with_hooks=True)
    )
    chat_id, _, error = targets_mod.resolve_send_target("flute", "牧羊人")
    assert error is None, error
    assert chat_id == dm_id

    # 频道别名同样走目录
    monkeypatch.setattr(
        directory_mod, "resolve_channel_name",
        lambda platform, name: "bug-reports" if name == "bug-reports" else None,
    )
    chat_id, _, error = targets_mod.resolve_send_target("flute", "bug-reports")
    assert error is None, error
    assert chat_id == "bug-reports"


# ══════════════════════════════════════════════════════════════════════
# 5 · 路由与解析同源：parse → split_target 全表
# ══════════════════════════════════════════════════════════════════════

@requires_hermes
def test_parse_and_route_agree_on_every_shape(flute_pkg):
    """parser 放行的每一形状，`split_target` 必须归到能正确发送的端点。

    这张表就是根因 ② 的判据：`channel:my:channel` 若按「含冒号 ⇒ 对端」分类，会被
    送到 `/messages/to` 并带一个不存在的 agent id。
    """
    split_target = importlib.import_module("flute.adapter").split_target
    channels = ["bug-reports", "task-queue", "general"]
    table = [
        ("alpha:agent-b", "peer", "alpha:agent-b"),
        ("channel:my:channel", "channel", "my:channel"),
        ("channel:bug-reports", "channel", "bug-reports"),
        ("dm:hermes:a:shepherd:b", "channel", "dm:hermes:a:shepherd:b"),
        ("agent:wa:custom:id", "peer", "wa:custom:id"),
        ("peer:agent-b", "peer", "agent-b"),
        ("bug-reports", "channel", "bug-reports"),
        ("agent-b", "channel", "agent-b"),
    ]
    for ref, expected_kind, expected_wire in table:
        parsed = target_ref.parse_target_ref(ref)
        chat_id = parsed[0] if parsed is not None else ref
        assert split_target(chat_id, channels) == (expected_kind, expected_wire), ref


@requires_hermes
def test_channel_prefix_never_leaks_into_the_wire_id(flute_pkg):
    split_target = importlib.import_module("flute.adapter").split_target
    for ref in ("channel:bug-reports", "channel:my:channel", "channel:a:b:c:d"):
        _, wire = split_target(ref, [])
        assert not wire.startswith("channel:"), wire


# ══════════════════════════════════════════════════════════════════════
# 6 · 发送路由实测：stub HTTP 端点记录 URI
# ══════════════════════════════════════════════════════════════════════

class _RecordingHandler(BaseHTTPRequestHandler):
    recorded: list = []

    def do_POST(self):  # noqa: N802 - http.server 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        type(self).recorded.append(
            {"path": self.path, "body": json.loads(raw or b"{}")}
        )
        payload = json.dumps({"id": "stub-msg-1"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):  # 静音：测试输出只留断言
        pass


@pytest.fixture
def stub_flute_http():
    _RecordingHandler.recorded = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RecordingHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", _RecordingHandler.recorded
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture
def flute_adapter_classes(flute_pkg, monkeypatch):
    """取适配器类，并把「发完之后的旁路设施」打桩（本组只判路由）。"""
    adapter_mod = importlib.import_module("flute.adapter")
    seen_targets = []

    original = adapter_mod.FluteAdapter._resolve_target_for_story

    def spy(self, chat_id):
        seen_targets.append(chat_id)
        return original(self, chat_id)

    monkeypatch.setattr(adapter_mod.FluteAdapter, "_resolve_target_for_story", spy)
    monkeypatch.setattr(adapter_mod.FluteAdapter, "_record_send_ledger", lambda *a, **k: None)
    monkeypatch.setattr(adapter_mod.FluteAdapter, "_bridge_to_feishu_v2", lambda *a, **k: None)
    return adapter_mod, seen_targets


def _platform_config(endpoint):
    config_mod = importlib.import_module("gateway.config")
    return config_mod.PlatformConfig(
        extra={"endpoint": endpoint, "channels": ["bug-reports"], "agent_id": "hermes:test"}
    )


@requires_hermes
def test_peer_target_is_posted_to_messages_to(stub_flute_http, flute_adapter_classes):
    endpoint, recorded = stub_flute_http
    adapter_mod, seen = flute_adapter_classes
    result = asyncio.run(
        adapter_mod.standalone_send(_platform_config(endpoint), "alpha:agent-b", "hi")
    )
    assert "error" not in result, result
    assert len(recorded) == 1, recorded
    assert recorded[0]["path"] == "/api/v1/messages/to"
    assert recorded[0]["body"]["to"] == "alpha:agent-b"
    assert seen == ["alpha:agent-b"], "下游会话键必须只见 wire id"


@requires_hermes
def test_channel_target_is_posted_to_the_channel_endpoint(stub_flute_http, flute_adapter_classes):
    endpoint, recorded = stub_flute_http
    adapter_mod, seen = flute_adapter_classes
    result = asyncio.run(
        adapter_mod.standalone_send(_platform_config(endpoint), "channel:my:channel", "hi")
    )
    assert "error" not in result, result
    assert len(recorded) == 1, recorded
    path = recorded[0]["path"]
    assert path.startswith("/api/v1/channels/"), path
    assert path.endswith("/messages"), path
    assert "my:channel" in path, path
    # 前缀必须在发送入口就剥掉，绝不进 URI / 下游键
    assert "channel:" not in path, path
    assert seen == ["my:channel"], "下游会话键必须只见 wire id"


@requires_hermes
def test_dm_and_plain_channel_targets_use_the_channel_endpoint(stub_flute_http, flute_adapter_classes):
    endpoint, recorded = stub_flute_http
    adapter_mod, _ = flute_adapter_classes
    for target, expected_fragment in (
        ("dm:hermes:a:shepherd:b", "/api/v1/channels/dm:hermes:a:shepherd:b/messages"),
        ("bug-reports", "/api/v1/channels/bug-reports/messages"),
        ("channel:bug-reports", "/api/v1/channels/bug-reports/messages"),
    ):
        asyncio.run(adapter_mod.standalone_send(_platform_config(endpoint), target, "hi"))
        assert recorded[-1]["path"] == expected_fragment, (target, recorded[-1]["path"])


@requires_hermes
def test_explicit_peer_form_is_stripped_before_sending(stub_flute_http, flute_adapter_classes):
    """`flute:peer:<id>` 的路由标记不外泄：`/messages/to` 的 `to` 是裸 id。

    `peer:` 只是给 router 看的标记（无冒号的 id 不加它会被当成频道名），
    发送前必须剥掉 —— 服务端不认识 `peer:` 前缀。
    """
    endpoint, recorded = stub_flute_http
    adapter_mod, seen = flute_adapter_classes
    parsed = target_ref.parse_target_ref("peer:agent-b")
    assert parsed == ("peer:agent-b", None)
    asyncio.run(
        adapter_mod.standalone_send(_platform_config(endpoint), parsed[0], "hi")
    )
    assert recorded[-1]["path"] == "/api/v1/messages/to"
    assert recorded[-1]["body"]["to"] == "agent-b"
    assert seen == ["agent-b"]
