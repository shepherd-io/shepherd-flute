"""接入自述（`GET /api/v1/onboarding` / `GET /api/v1/health` / `.env.example`）验收测试

自述是**给机器读的产品接口**：读不到、读错、照着配不通，接入方就卡在第一步。
本文件逐条断言（判据都放在 HTTP / 文件层，不 import 内部函数代替真实验证）：

  1. `/api/v1/health` 200 且形状稳定；`protocol_version` 与 `/api/v1/protocol` 一致
  2. `/api/v1/onboarding` 200，带齐 `{protocol_version, min_adapter, endpoints,
     adapters, env, checks}`；`protocol_version` / `contract_fingerprint` 与协议真源一致
  3. `adapters[].latest` 与 `/adapters/index.json` **逐字一致**（脚本比对，不一致即失败），
     且 `install` / `manifest` 指向的地址真的能下载（不是编出来的路径）
  4. `env[]` 里每个变量都在**代码里真实被读取**（grep 佐证），且默认值与
     `.env.example` 逐字一致；`.env.example` 未漂移（`render_env_example()` 现算比对）
  5. `checks[]` 能被机器直接执行：按 `method/path` 打一遍，状态码与 `expect_keys` 都对得上
  6. 文档面无实例痕迹：`.env.example` 与 `docs/ONBOARDING.md` 里没有 IPv4 / 绝对 home
     路径 / 平台长 ID（自述是公开接口，泄露一次就收不回来）
"""

from __future__ import annotations

import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
ONBOARDING_MD = REPO_ROOT / "docs" / "ONBOARDING.md"
ENV_EXAMPLE = REPO_ROOT / ".env.example"

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import adapter_dist  # noqa: E402
import onboarding  # noqa: E402
import protocol_spec  # noqa: E402

#: 自述 `env[]` 必须能在这些文件里找到「真实读取」的痕迹（服务端产品代码）
SERVER_SOURCES = [
    "server.py", "db.py", "files.py", "im_events.py",
    "agent_progress.py", "reactions.py", "unified_delivery.py",
]


def _raw_get(base: str, path: str):
    try:
        with urllib.request.urlopen(base + path, timeout=10) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:  # noqa: F821 (urllib.error 由 urllib.request 带入)
        return exc.code, exc.read()


def _server_source_text() -> str:
    return "\n".join((REPO_ROOT / name).read_text(encoding="utf-8") for name in SERVER_SOURCES)


@pytest.fixture
def payload(client) -> dict:
    status, body = client.get("/onboarding")
    assert status == 200, f"/api/v1/onboarding -> {status} {body}"
    return body


# ══════════════════════════════════════════════════════════════════
#  1. 存活探针
# ══════════════════════════════════════════════════════════════════

def test_health_is_200_and_matches_protocol_version(client):
    status, body = client.get("/health")
    assert status == 200, body
    assert body["ok"] is True
    assert body["service"] == "flute"
    assert body["db"] == "ok"

    status, proto = client.get("/protocol")
    assert status == 200
    assert body["protocol_version"] == proto["protocol_version"]


# ══════════════════════════════════════════════════════════════════
#  2. 自述形状与「同源」
# ══════════════════════════════════════════════════════════════════

def test_onboarding_shape_and_same_source(payload, client):
    for key in ("protocol_version", "contract_fingerprint", "min_adapter",
                "endpoints", "adapters", "env", "checks"):
        assert key in payload, f"缺字段 {key}"

    status, proto = client.get("/protocol")
    assert status == 200
    # 同源：协议属性一律来自真源，自述不许自己写一份
    assert payload["protocol_version"] == proto["protocol_version"] == protocol_spec.get_spec().version
    assert payload["contract_fingerprint"] == proto["contract_fingerprint"]

    # min_adapter 的下限来自真源 adapters[].min_supported_version
    spec = protocol_spec.get_spec()
    assert payload["min_adapter"] == {
        a["name"]: a["min_supported_version"] for a in spec.adapters
    }

    # 端点表：真源里登记过的（GET/POST 同 path 合并）必须逐字出现在自述里
    for item in spec.raw["endpoints"]:
        path = item["path"]
        assert path in payload["endpoints"], f"自述缺协议端点 {path}"
        assert item["method"] in payload["endpoints"][path]

    # 三条产品面端点必须在（接入时最先打的就是它们）
    for path in ("/api/v1/health", "/api/v1/onboarding", "/adapters/index.json"):
        assert "GET" in payload["endpoints"].get(path, {}), f"自述缺 {path}"


def test_onboarding_env_entries_have_all_fields(payload):
    for entry in payload["env"]:
        assert set(entry) == {"name", "group", "required", "default", "note"}
        assert entry["name"].startswith("FLUTE_"), entry
        assert isinstance(entry["required"], bool)
        assert entry["note"], entry


# ══════════════════════════════════════════════════════════════════
#  3. 适配器：与分发清单一致 + install 地址真的能下
# ══════════════════════════════════════════════════════════════════

def test_adapters_latest_matches_distribution_index(payload, client):
    index = adapter_dist.index()
    _, body = _raw_get(client.base, "/adapters/index.json")
    http_index = json.loads(body)
    assert http_index == index, "分发清单磁盘现算值与 HTTP 响应不一致"

    by_name = {a["name"]: a for a in index["adapters"]}
    assert payload["adapters"], "自述里没有任何适配器"
    for entry in payload["adapters"]:
        assert entry["name"] in by_name, entry["name"]
        # 逐字比对：latest 只有一个真源（各版本目录的 manifest.json）
        assert entry["latest"] == by_name[entry["name"]]["latest"], (
            f"{entry['name']}: 自述 latest={entry['latest']} "
            f"≠ 分发清单 latest={by_name[entry['name']]['latest']}"
        )
        assert entry["versions"] == by_name[entry["name"]]["versions"]


def test_adapters_install_and_manifest_are_downloadable(payload, client):
    for entry in payload["adapters"]:
        for key in ("install", "manifest"):
            status, body = _raw_get(client.base, entry[key])
            assert status == 200, f"{entry[key]} -> {status}"
            assert body, f"{entry[key]} 是空的"
        # 清单可解析，且与自述里的协议区间一致（区间来自清单，不是抄的）
        _, raw = _raw_get(client.base, entry["manifest"])
        manifest = json.loads(raw)
        assert manifest["version"] == entry["latest"]
        assert entry["protocol_min"] == manifest["protocol_min"]
        assert entry["protocol_max"] == manifest["protocol_max"]


# ══════════════════════════════════════════════════════════════════
#  4. 环境变量：真被读取 + 与 .env.example 一致 + 未漂移
# ══════════════════════════════════════════════════════════════════

def _env_example_map() -> dict:
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    return {
        m.group(1): m.group(2)
        for m in re.finditer(r"^#\s*(FLUTE_[A-Z0-9_]+)=(.*)$", text, re.MULTILINE)
    }


def test_every_documented_env_var_is_actually_read(payload):
    """`env[]` 里的每个变量都必须在服务端代码里出现（否则就是编的旋钮）。"""
    source = _server_source_text()
    unread = [e["name"] for e in onboarding.ENV_VARS if e["name"] not in source]
    assert not unread, f"这些变量在服务端代码里从未被读取：{unread}"

    # 自述下发的就是同一份表
    assert [e["name"] for e in payload["env"]] == [e["name"] for e in onboarding.env_entries()]


def test_env_example_matches_table_and_defaults():
    expected = {e["name"]: e["default"] for e in onboarding.ENV_VARS}
    actual = _env_example_map()
    assert actual == expected, (
        "`.env.example` 与环境变量表不一致（缺项 / 多项 / 默认值不同）："
        f"{sorted(set(actual) ^ set(expected)) or '仅默认值不同'}"
    )
    # 反向：文档里不许有表外的变量（表是真源）
    assert set(actual) <= set(expected)


def test_env_example_is_not_stale():
    content = onboarding.render_env_example()
    assert ENV_EXAMPLE.read_text(encoding="utf-8") == content, (
        "`.env.example` 已漂移，跑 `python3 scripts/gen_env_example.py` 重生成"
    )


# ══════════════════════════════════════════════════════════════════
#  5. checks[] 能被机器直接执行
# ══════════════════════════════════════════════════════════════════

def test_checks_are_executable(payload, client):
    assert payload["checks"], "checks 为空"
    for check in payload["checks"]:
        assert {"name", "method", "path", "expect_status", "expect_keys"} <= set(check)
        path = check["path"].replace("{adapter}", "hermes").replace(
            "{version}", payload["adapters"][0]["latest"] if payload["adapters"] else "1.0.0"
        )
        if path.startswith("/api/v1"):
            status, body = client.get(path[len("/api/v1"):])
        else:
            status, raw = _raw_get(client.base, path)
            body = json.loads(raw)
        assert status == check["expect_status"], f"{check['name']}: {path} -> {status} {body}"
        for key in check["expect_keys"]:
            assert key in body, f"{check['name']}: 响应缺 {key}"


# ══════════════════════════════════════════════════════════════════
#  6. 公开文档面不带实例痕迹
# ══════════════════════════════════════════════════════════════════

def test_docs_have_no_instance_traces():
    targets = [ENV_EXAMPLE]
    if ONBOARDING_MD.exists():
        targets.append(ONBOARDING_MD)
    else:
        pytest.fail("docs/ONBOARDING.md 不存在（接入指南是交付物之一）")

    banned = {
        "IPv4": re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"),
        "绝对 home 路径": re.compile(r"/home/[A-Za-z0-9._-]+"),
        "飞书 open_id": re.compile(r"\bou_[A-Za-z0-9]{10,}"),
        "飞书 app_id": re.compile(r"\bcli_[A-Za-z0-9]{10,}"),
    }
    for path in targets:
        text = path.read_text(encoding="utf-8")
        for label, pattern in banned.items():
            hits = pattern.findall(text)
            assert not hits, f"{path.name} 含{label}：{hits[:3]}"
