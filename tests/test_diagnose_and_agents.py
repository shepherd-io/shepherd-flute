"""诊断与可见性 · `/api/v1/diagnose` + `/api/v1/agents`（S3 验收标准 3、4）
================================================================================

> 「别让每只羊重复付一次定位成本」—— 差在哪、怎么修，由服务端算好（设计 §5.5）。
> 「不用等某只羊报错，看管理界面就知道谁该升级」（设计 §5.7）。

本文件走**真实 HTTP**（两个端点都是服务端契约，不能只测纯函数）：
  * `/diagnose?adapter=&version=` → `missing_types` / `conformance_cases` / `fix_options`
    （修复项含「升级到 >= x.y.z」与精确到文件行号的「手工修改点」）
  * `/agents` → 每个 agent 的 `adapter_version` 与协议状态（ok / adapter_stale /
    server_stale / breaking / unnegotiated）
  * 参数校验：缺参 400、版本非 semver 400
"""

import itertools
import os
import urllib.parse

import pytest

from protocol_spec import get_spec

import flute_ws as ws

pytest.importorskip("websockets")

SPEC = get_spec()
_fresh = itertools.count(200)

#: 变更日志覆盖区之内（3.0.0 < v < 4.2.0）、且别的用例都不会用到这个版本号 ——
#: 于是「有没有同版本的实测声明」这件事在本文件里可复现。
DIAG_VERSION = "3.1.4"
#: 没有任何客户端会声明这个版本 → 「版本对不上」这条分支可复现。
DIAG_OTHER_VERSION = "3.1.5"
#: 一个「改了 request 之前」的旧适配器：会发 done，不认识新主名 deliver
LEGACY_CLAIMS = ["chat", "task", "feedback", "reply", "query", "answer", "done"]

#: 真源里 hermes 适配器的最低可用版本（fix_options[upgrade] 的落点）
HERMES_MIN_VERSION = "1.2.0"


@pytest.fixture
def identity(client):
    """每次唯一的客户端身份：(agent_id, flute_token, display_name)。"""
    n = next(_fresh)
    agent_id = f"diag:{n}"
    display = f"诊断{n}"
    return agent_id, ws.issue_token(client, agent_id, display), display


def _agents_by_id(client):
    status, data = client.get("/agents")
    assert status == 200, data
    return {a["agent_id"]: a for a in data}


def _protocol_of(client, agent_id):
    directory = _agents_by_id(client)
    assert agent_id in directory, f"{agent_id} not in directory"
    return directory[agent_id]["protocol"]


def _new_peer(client, tag):
    """再造一个唯一身份（同一个用例里要多个客户端时用）。"""
    n = next(_fresh)
    agent_id = f"diag:{tag}{n}"
    display = f"诊断{tag}{n}"
    return agent_id, ws.issue_token(client, agent_id, display), display


# ═══════════════════════════════════════════════════════════════
#  ① /diagnose：差异清单 + 修复项（验收 3）
# ═══════════════════════════════════════════════════════════════

def test_diagnose_returns_missing_types_cases_and_fix_options(client):
    status, payload = client.get(f"/diagnose?adapter=hermes&version={DIAG_VERSION}")
    assert status == 200, payload

    assert payload["adapter"] == "hermes"
    assert payload["adapter_version"] == DIAG_VERSION
    assert payload["adapter_known"] is True
    assert payload["server_protocol"] == SPEC.version
    assert payload["server_fingerprint"] == SPEC.fingerprint
    # 3.1.4 在变更日志覆盖区内 → 按版本即可推出缺什么（不必握手）
    assert payload["basis"] == "version"
    assert payload["missing_types"] == ["deliver", "request"]

    # conformance 用例：可回放（given → when → expect），且与缺失类型相关
    cases = payload["conformance_cases"]
    assert cases, "缺失类型必须能给出可回放的一致性用例"
    assert any(c["name"] == "new_conversation__request" for c in cases)
    for case in cases:
        assert {"name", "given", "when", "expect", "reason"} <= set(case)
        assert case["expect"] in ("allowed", "rejected")
        assert set(case["types"]) & set(payload["missing_types"]), \
            f"用例 {case['name']} 与缺失类型无关"

    # 修复项：升级（推荐）+ 手工修改点 + 兜底通道
    kinds = [opt["kind"] for opt in payload["fix_options"]]
    assert kinds[0] == "upgrade" and "manual" in kinds and "fallback" in kinds
    upgrade = next(o for o in payload["fix_options"] if o["kind"] == "upgrade")
    assert upgrade["min_version"] == HERMES_MIN_VERSION
    assert f">= {HERMES_MIN_VERSION}" in upgrade["text"]
    manual = next(o for o in payload["fix_options"] if o["kind"] == "manual")
    assert "手工修改" in manual["text"]
    for t in payload["missing_types"]:
        assert t in manual["text"], "手工修改点要点名缺哪些类型"
    assert manual["search"], "定位不到文件时也要给可检索的白名单锚点"
    # 定位到行号时 file 必须真实存在；没配置环境变量时退化为「按 search 检索」
    assert "file" in manual and (manual["file"] is None or os.path.exists(manual["file"]))


def test_diagnose_flags_a_version_older_than_the_change_log(client):
    """版本早于变更日志覆盖范围 → 明确说「按版本算不准了，让适配器上报声明的类型」。"""
    status, payload = client.get("/diagnose?adapter=hermes&version=1.0.0")
    assert status == 200, payload
    assert payload["version_too_old"] is True
    assert payload["change_log_coverage_since"] == "3.0.0"
    assert any(o["kind"] == "handshake" for o in payload["fix_options"])


def test_diagnose_without_missing_types_suggests_nothing_to_fix(client):
    status, payload = client.get(f"/diagnose?adapter=hermes&version={SPEC.version}")
    assert status == 200, payload
    assert payload["missing_types"] == []
    assert payload["conformance_cases"] == []
    assert payload["fix_options"] == []
    assert "version_too_old" not in payload


def test_diagnose_needs_at_least_one_parameter(client):
    status, data = client.get("/diagnose")
    assert status == 400
    assert "adapter" in data["error"]


def test_diagnose_rejects_a_non_semver_version(client):
    status, data = client.get("/diagnose?adapter=hermes&version=latest")
    assert status == 400
    assert "semver" in data["error"]


def test_diagnose_unknown_adapter_still_offers_the_generic_fix_options(client):
    status, payload = client.get(f"/diagnose?adapter=nobody&version={DIAG_VERSION}")
    assert status == 200, payload
    assert payload["adapter_known"] is False
    assert payload["missing_types"] == ["deliver", "request"]
    assert [o["kind"] for o in payload["fix_options"]] == ["upgrade", "manual", "fallback"]


# ── 已握手实测 > 按版本猜，但只认「版本一致」的那条 ──────────────

def test_diagnose_prefers_the_measured_claims_of_a_matching_client(client, ws_url, identity):
    agent_id, token, _display = identity
    ws.ws_session(ws_url, token, ack=ws.hello_ack(
        "hermes", DIAG_VERSION, SPEC.version, "sha256:stale", LEGACY_CLAIMS))

    status, payload = client.get(f"/diagnose?adapter=hermes&version={DIAG_VERSION}")
    assert status == 200, payload
    assert payload["negotiated"] is True
    assert payload["negotiated_agent_id"] == agent_id
    assert payload["reported_adapter_version"] == DIAG_VERSION
    assert payload["basis"] == "claimed_types"
    assert payload["missing_types"] == ["deliver", "request"]


def test_diagnose_ignores_a_client_reporting_a_different_version(client, ws_url, identity):
    """不同版本的另一只羊的声明不是本次询问对象的能力 —— 否则答非所问。"""
    _agent_id, token, _display = identity
    ws.ws_session(ws_url, token, ack=ws.hello_ack(
        "hermes", "8.8.8", SPEC.version, SPEC.fingerprint, SPEC.message_type_names()))

    status, payload = client.get(f"/diagnose?adapter=hermes&version={DIAG_OTHER_VERSION}")
    assert status == 200, payload
    assert payload["negotiated"] is False
    assert payload["negotiated_agent_id"] is None
    assert payload["basis"] == "version", "版本对不上 → 退回按版本回算"
    assert payload["missing_types"] == ["deliver", "request"]


# ═══════════════════════════════════════════════════════════════
#  ② /agents：谁该升级一眼可见（验收 4）
# ═══════════════════════════════════════════════════════════════

def test_agents_exposes_adapter_version_and_protocol_status(client, ws_url):
    ok_id, ok_token, ok_display = _new_peer(client, "ok")
    ws.ws_session(ws_url, ok_token, ack=ws.hello_ack(
        "hermes", "9.9.9", SPEC.version, SPEC.fingerprint, SPEC.message_type_names()))

    stale_id, stale_token, _ = _new_peer(client, "stale")
    # 一个「改了 request 之前」的旧适配器：只声明到 done，且协议版本落在 4.1.0
    # → 4.3.0 的「别名改主名」正中它已使用的路径 → L2 / breaking
    ws.ws_session(ws_url, stale_token, ack=ws.hello_ack(
        "hermes", "1.0.0", "4.1.0", "sha256:stale", LEGACY_CLAIMS))

    old_id, old_token, _ = _new_peer(client, "old")
    ws.ws_session(ws_url, old_token)               # 连接但不握手 = 老客户端

    directory = _agents_by_id(client)

    # 契约一致 → ok
    ok = directory[ok_id]["protocol"]
    assert ok["status"] == "ok" and ok["change_class"] == "L0"
    assert ok["adapter_name"] == "hermes" and ok["adapter_version"] == "9.9.9"
    assert ok["negotiated"] is True and ok["missing_types"] == []

    # 旧适配器 → 状态 + 版本 + 缺什么，一眼可见
    stale = directory[stale_id]["protocol"]
    assert stale["status"] == "breaking"
    assert stale["adapter_version"] == "1.0.0"
    assert stale["missing_types"] == ["deliver", "request"]
    assert stale["responsibility"] == "adapter"
    assert stale["fix_hint"].strip(), "运维看到的状态要能指导下一步动作"

    # 未握手 → unnegotiated（不是报错），也给一句可读说明
    old = directory[old_id]["protocol"]
    assert old["status"] == "unnegotiated"
    assert old["negotiated"] is False and old["adapter_version"] == ""
    assert old["fix_hint"].strip()

    # 老消费者的字段没被破坏；状态取值只能来自真源
    assert {"agent_id", "display_name", "framework", "online", "protocol"} <= set(directory[ok_id])
    for entry in directory.values():
        assert entry["protocol"]["status"] in SPEC.status_values()

    # ?name= 分支（单条查询）也要带协议状态
    status, one = client.get(f"/agents?name={urllib.parse.quote(ok_display)}")
    assert status == 200, one
    assert isinstance(one, dict) and one["protocol"]["adapter_version"] == "9.9.9"
