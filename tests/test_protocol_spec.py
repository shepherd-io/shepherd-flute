"""协议真源契约测试 · spec/protocol.yaml ←→ 派生产物 / 定级 / 预检
=========================================================================

验收对照（S2 卡 §验收标准）：
  1. 缺类型回算正确（`missing_types`）
  2. `extra_types` 方向正确（客户端多 → 服务端旧）
  3. L0 / L1 / L2 / L3 四类判定各一例，且 change_class ↔ status 映射与真源一致
  4. `fix_hint` 非空、点名缺失类型（可直接展示给用户）
  5. 回归：老客户端不握手 → 旧行为且不报错（在 test_handshake.py / test_delivery_precheck.py）
  6. 回归：现有 8 类型语义与状态机规则不变（由既有 42 条测试保证）
  7. 投递预检 / `/diagnose`（S3 范围）在 test_delivery_precheck.py 走真实 HTTP

本文件只测纯逻辑（不启服务），保证「一处改，四处同步」的四处真的同源。
"""

import copy
import importlib.machinery
import importlib.util
import json
import os
import re
import subprocess
import sys

import pytest

from protocol_spec import (
    DERIVED_DIR,
    SPEC_PATH,
    STATUS_ADAPTER_STALE,
    STATUS_BREAKING,
    STATUS_OK,
    STATUS_SERVER_STALE,
    STATUS_UNNEGOTIATED,
    ProtocolSpec,
    compute_fingerprint,
    get_spec,
    mini_yaml_load,
    normalize_hello_ack,
    reset_spec_cache,
)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLI = os.path.join(REPO_ROOT, "cli", "flute")


@pytest.fixture(scope="module")
def spec():
    return get_spec()


# ═══════════════════════════════════════════════════════════════
#  ① 真源可被两种解析器一致读出（PyYAML 缺失时的兜底可信）
# ═══════════════════════════════════════════════════════════════

def test_mini_parser_matches_pyyaml_on_the_real_spec():
    yaml = pytest.importorskip("yaml")
    with open(SPEC_PATH, encoding="utf-8") as f:
        text = f.read()
    assert mini_yaml_load(text) == yaml.safe_load(text)


def test_mini_parser_handles_quotes_comments_and_flow_lists():
    doc = """
# 注释
a: 1
b: "引号 # 不是注释"
c: '单引号'
d: true
e:
  - x
  - y: 2
    z: [1, 2, 'three']
f: []
g: null
h: 1.5
"""
    assert mini_yaml_load(doc) == {
        "a": 1, "b": "引号 # 不是注释", "c": "单引号", "d": True,
        "e": ["x", {"y": 2, "z": [1, 2, "three"]}],
        "f": [], "g": None, "h": 1.5,
    }


# ═══════════════════════════════════════════════════════════════
#  ② 指纹 = 只对「影响下游的部分」敏感
# ═══════════════════════════════════════════════════════════════

def test_fingerprint_ignores_docs_versions_and_local_policy(spec):
    raw = spec.raw
    edited = copy.deepcopy(raw)
    edited["protocol"]["version"] = "99.0.0"
    edited["message_types"][0]["summary"] = "换个说法"
    edited["adapters"][0]["min_supported_version"] = "99.0.0"
    edited["fix_templates"]["upgrade"] = "另一句话术"
    # tolerance / breaking 是本地变更策略（属于 change_log 的语义），不进指纹
    edited["message_types"][2]["tolerance"] = "legacy"
    edited["message_types"][2]["breaking"] = False
    assert compute_fingerprint(edited) == spec.fingerprint


@pytest.mark.parametrize("mutate", [
    lambda r: r["message_types"].append({"name": "broadcast", "summary": "新增类型"}),
    lambda r: r["state_machine"]["transitions"]["reply"].append("query"),
    lambda r: r["state_machine"].__setitem__("feedback_limit", 5),
    lambda r: r["fields"].append({"name": "urgency", "required": True}),
    lambda r: r["fields"][4].__setitem__("required", True),
    lambda r: r["endpoints"].append({"method": "GET", "path": "/api/v1/whatever"}),
    lambda r: r["transport"].append({"kind": "grpc", "path": "/grpc", "auth": "none"}),
    lambda r: r["deprecated_aliases"].append({"alias": "finish", "canonical": "deliver"}),
])
def test_fingerprint_tracks_structural_changes(spec, mutate):
    edited = copy.deepcopy(spec.raw)
    mutate(edited)
    assert compute_fingerprint(edited) != spec.fingerprint


# ═══════════════════════════════════════════════════════════════
#  ②b 指纹的「稳定」要求：同源同值（含跨进程）+ 注释/键序无关
# ═══════════════════════════════════════════════════════════════

def test_fingerprint_is_stable_across_reloads_and_processes(spec):
    """同一份 yaml 反复计算必须一致 —— 含跨进程（哈希随机化不得影响结果）。"""
    assert compute_fingerprint(spec.raw) == spec.fingerprint
    assert compute_fingerprint(copy.deepcopy(spec.raw)) == spec.fingerprint

    # 键序无关：顶层与嵌套条目的 key 顺序打乱都不得改变指纹
    shuffled = {k: spec.raw[k] for k in reversed(list(spec.raw))}
    assert compute_fingerprint(shuffled) == spec.fingerprint
    nested = copy.deepcopy(spec.raw)
    for section in ("message_types", "fields", "endpoints", "transport"):
        nested[section] = [
            {k: item[k] for k in reversed(list(item))} for item in nested[section]
        ]
    assert compute_fingerprint(nested) == spec.fingerprint

    # 跨进程：不同 PYTHONHASHSEED 下重算，必须得到同一个值
    for seed in ("0", "12345"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        proc = subprocess.run(
            [sys.executable, "-c",
             "import protocol_spec as p; print(p.get_spec().fingerprint)"],
            cwd=REPO_ROOT, capture_output=True, text=True, env=env,
        )
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout.strip() == spec.fingerprint, f"PYTHONHASHSEED={seed} 下指纹漂移"


def test_fingerprint_is_blind_to_comments_in_the_text(spec):
    """仅改注释（增 / 删 / 改）不得改变指纹 —— 注释不是契约。"""
    with open(SPEC_PATH, encoding="utf-8") as f:
        text = f.read()

    # 增：顶部与尾部各加注释
    commented = "# 顶部注释（不应影响指纹）\n" + text + "\n# 尾部注释\n# 又一行\n"
    assert compute_fingerprint(mini_yaml_load(commented)) == spec.fingerprint
    yaml = pytest.importorskip("yaml")
    assert compute_fingerprint(yaml.safe_load(commented)) == spec.fingerprint

    # 删：去掉全部整行注释
    stripped = "\n".join(
        line for line in text.splitlines() if not line.lstrip().startswith("#")
    )
    assert compute_fingerprint(mini_yaml_load(stripped)) == spec.fingerprint


# ═══════════════════════════════════════════════════════════════
#  ③ 派生产物与真源同步（漂移守卫）
# ═══════════════════════════════════════════════════════════════

def test_derived_artifacts_match_the_checked_in_files(spec):
    artifacts = spec.derived_artifacts()
    assert set(artifacts) == {"mcp_tool_schema.json", "conformance_cases.json", "summary.json"}
    for name, content in artifacts.items():
        path = os.path.join(DERIVED_DIR, name)
        assert os.path.exists(path), f"缺少派生产物 {name}（跑 scripts/gen_protocol_artifacts.py）"
        with open(path, encoding="utf-8") as f:
            assert f.read() == content, f"派生产物已漂移：{name}"


def test_generator_check_mode_is_clean():
    proc = subprocess.run(
        [sys.executable, os.path.join(REPO_ROOT, "scripts", "gen_protocol_artifacts.py"), "--check"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


# ═══════════════════════════════════════════════════════════════
#  ④ 四处消费面都真的由真源生成
# ═══════════════════════════════════════════════════════════════

def test_mcp_tool_schema_is_generated_from_the_spec(spec):
    schema = spec.mcp_tool_schema()
    assert schema["name"] == "flute_send"
    props = schema["input_schema"]["properties"]
    assert props["type"]["enum"] == spec.message_type_names()
    assert schema["input_schema"]["required"] == spec.required_body_keys() == ["to", "content"]
    assert schema["x-protocol"]["contract_fingerprint"] == spec.fingerprint
    assert schema["x-protocol"]["state_machine"]["openers"] == spec.openers
    # 每个类型都要在 type 描述里出现（描述也是生成的）
    for t in spec.message_type_names():
        assert t in props["type"]["description"]


def test_conformance_cases_cover_every_type_and_agree_with_the_state_machine(spec):
    cases = spec.conformance_cases()
    assert cases, "conformance 用例不能为空"
    names = [c["name"] for c in cases]
    assert len(names) == len(set(names)), "用例名必须唯一"

    covered = set()
    for case in cases:
        assert case["expect"] in ("allowed", "rejected")
        assert isinstance(case["given"], list) and case["when"]
        covered |= set(case["types"])
        assert case["reason"]

        # 每条用例的期望必须与状态机判定一致（真源自证）；
        # 唯一的例外是反馈上限用例 —— 它考的是计数而不是转移表。
        last = case["given"][-1] if case["given"] else None
        transition_allows = spec.is_allowed(last, case["when"])
        if case["rule"] == "feedback_limit":
            assert transition_allows, "上限用例的转移本身必须是合法的"
            assert case["expect"] == "rejected"
        else:
            assert (case["expect"] == "allowed") == transition_allows, case["name"]

    assert covered == set(spec.message_type_names())


def test_cli_choices_and_help_come_from_the_spec(spec):
    proc = subprocess.run([sys.executable, CLI, "send", "--help"],
                          cwd=REPO_ROOT, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    out = re.sub(r"\s+", " ", proc.stdout)  # argparse 会按终端宽度折行
    for t in spec.message_type_names():
        assert t in out, f"CLI help 缺少类型 {t}"
    assert "严格类型: request, deliver" in out, out
    proc2 = subprocess.run([sys.executable, CLI, "--help"], cwd=REPO_ROOT,
                           capture_output=True, text=True)
    assert "diagnose" in proc2.stdout and "protocol" in proc2.stdout


# ═══════════════════════════════════════════════════════════════
#  ④b 类型清单只有一份（手写残留守卫）+ 增类型跟随
# ═══════════════════════════════════════════════════════════════

# 产品代码（可执行面）。测试与文档里的类型清单属于「断言 / 说明」，不在守卫范围。
PRODUCT_FILES = (
    "server.py",
    "db.py",
    "protocol_spec.py",
    "cli/flute",
    "scripts/gen_protocol_artifacts.py",
)


def _product_source(rel):
    with open(os.path.join(REPO_ROOT, rel), encoding="utf-8") as f:
        return f.read()


def _load_cli_module():
    """按路径加载无扩展名的 `cli/flute`（真跑一遍它的 choices 解析）。"""
    loader = importlib.machinery.SourceFileLoader("flute_cli_under_test", CLI)
    module_spec = importlib.util.spec_from_loader(loader.name, loader)
    assert module_spec is not None
    module = importlib.util.module_from_spec(module_spec)
    loader.exec_module(module)
    return module


def test_no_handwritten_type_list_residue(spec):
    """仓库里「类型清单」只允许存在一份：`spec/protocol.yaml`。

    判定：产品代码中**一行内出现 >= 3 个带引号的类型名** = 第二份手写清单；
    它不会随真源升级而更新（本卡的起因正是 CLI 里的硬编码列表）。
    """
    names = set(spec.message_type_names())
    quoted = re.compile(r"""['"]([a-z_]+)['"]""")
    offenders = []
    for rel in PRODUCT_FILES:
        for lineno, line in enumerate(_product_source(rel).splitlines(), 1):
            hits = names & set(quoted.findall(line))
            if len(hits) >= 3:
                offenders.append(f"{rel}:{lineno}: {sorted(hits)}")
    assert not offenders, (
        "存在手写类型清单残留（应改为从真源生成）:\n  " + "\n  ".join(offenders)
    )


def test_protocol_version_has_exactly_one_source(spec):
    """协议版本只有一处真源：`spec/protocol.yaml` → `protocol.version`。

    判定：**产品代码里不得再出现协议版本字面量**（当前值）。第二份会在改版时漏改一处，
    于是「框架适配器版本 / 服务端改动序号 / 协议版本」三把尺子互相打架 —— 公开前要能靠
    机器拦住它，而不是靠人记得。
    """
    literal = spec.version
    offenders = []
    for rel in PRODUCT_FILES:
        for lineno, line in enumerate(_product_source(rel).splitlines(), 1):
            if literal in line:
                offenders.append(f"{rel}:{lineno}: {line.strip()}")
    assert not offenders, (
        f"协议版本字面量 {literal} 出现在唯一真源（spec/protocol.yaml）之外，"
        "请改为读真源（protocol_spec.protocol_version()）:\n  " + "\n  ".join(offenders)
    )


def test_version_shortcut_reads_the_single_source(spec):
    """`python3 protocol_spec.py --version` = 唯一字段的一行命令取法。"""
    proc = subprocess.run(
        [sys.executable, "protocol_spec.py", "--version"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == spec.version

    # 无参数自述里也带着同一个值（同一处真源派生）
    proc2 = subprocess.run(
        [sys.executable, "protocol_spec.py"], cwd=REPO_ROOT, capture_output=True, text=True,
    )
    assert proc2.returncode == 0, proc2.stderr
    assert f"protocol {spec.version}" in proc2.stdout


def test_cli_choices_come_from_the_source_not_a_local_copy(spec):
    """CLI 运行时真的从真源取 choices / help，而不是内置副本。"""
    text = _product_source("cli/flute")
    assert "TYPE_CHOICES = _SPEC.cli_choices()" in text
    # 连退化分支也不许再摆一份类型清单
    assert '"chat"' not in text and "'chat'" not in text

    module = _load_cli_module()
    assert list(module.TYPE_CHOICES) == spec.message_type_names()
    assert module.TYPE_HELP == spec.cli_type_help()


def test_server_type_judgements_come_from_the_source(spec):
    """服务端的类型判断同样由真源派生 —— 服务端也不许有第二份类型知识。"""
    assert set(spec.closing_types()) == {"deliver", "answer", "done"}
    assert spec.is_bypass("chat") and not spec.is_bypass("task")
    assert spec.default_message_type() == "chat"

    text = _product_source("server.py")
    assert "NOT IN ('deliver', 'done', 'answer')" not in text, "重复需求兜底的闭合类型必须来自真源"
    assert 'body.get("msg_type", "chat")' not in text, "缺省类型必须来自真源"
    assert 'msg_type == "chat"' not in text and 'msg_type != "chat"' not in text
    assert "SPEC.closing_types()" in text
    assert "SPEC.is_bypass(msg_type)" in text
    assert "SPEC.default_message_type()" in text


def test_new_type_in_the_source_propagates_to_every_consumer(spec):
    """增类型跟随：往真源加一类 → CLI choices / 服务端校验表 / MCP schema /
    conformance 用例全部自动跟随（四处同步，不改一行代码）。"""
    raw = copy.deepcopy(spec.raw)
    raw["message_types"].append({
        "name": "broadcast",
        "summary": "全员广播（本用例新增的类型）",
        "opens_conversation": True,
        "closes_conversation": False,
        "bypasses_state_machine": False,
        "tolerance": "strict",
        "breaking": True,
        "introduced": "4.4.0",
    })
    raw["state_machine"]["openers"].append("broadcast")
    raw["state_machine"]["transitions"]["task"].append("broadcast")
    raw["state_machine"]["transitions"]["broadcast"] = ["deliver"]
    grown = ProtocolSpec(raw)

    # ① CLI choices（本卡要替代的那份硬编码列表）
    assert "broadcast" in grown.cli_choices()
    # ② 服务端校验表：开新会话 / 转移 / 严格类型
    assert grown.is_allowed(None, "broadcast")
    assert grown.is_allowed("task", "broadcast")
    assert grown.is_strict("broadcast")
    # ③ MCP 工具 schema
    enum = grown.mcp_tool_schema()["input_schema"]["properties"]["type"]["enum"]
    assert "broadcast" in enum
    # ④ conformance 用例
    assert "broadcast" in {t for c in grown.conformance_cases() for t in c["types"]}
    # 指纹随之改变，且握手帧带的是新指纹
    assert grown.fingerprint != spec.fingerprint
    assert grown.hello_payload()["contract_fingerprint"] == grown.fingerprint
    # 回归：老类型语义不受影响
    assert grown.alias_map == spec.alias_map
    assert grown.feedback_limit == spec.feedback_limit


# ═══════════════════════════════════════════════════════════════
#  ⑤ 差集回算 + 变更分级（验收 1、2、3、4）
#     · 验收 1/2：缺类型 → 客户端旧；多类型 → 服务端旧（方向必须双向可报）
#     · 验收 3：L0 / L1 / L2 / L3 四类各一例，断言 change_class ↔ status 映射
#     · 验收 4：fix_hint 非空、点名缺失类型（适配器可直接展示给用户）
# ═══════════════════════════════════════════════════════════════

def _report(spec, *, claims=None, fingerprint="sha256:deadbeef", version=None, **kw):
    return spec.evaluate_client(
        claimed_types=claims,
        contract_fingerprint=fingerprint,
        protocol_version=version,
        **kw,
    )


def _all_but(spec, missing_type):
    """除某个类型外全部声明 —— 造「缺一类」的客户端。"""
    return [t for t in spec.message_type_names() if t != missing_type]


def test_l0_same_fingerprint_never_alarms(spec):
    result = spec.classify_change(client_fingerprint=spec.fingerprint,
                                  claimed_types=spec.message_type_names(),
                                  client_version=spec.version)
    assert result["change_class"] == "L0"
    report = spec.evaluate_client(claimed_types=spec.message_type_names(),
                                  contract_fingerprint=spec.fingerprint,
                                  protocol_version=spec.version)
    assert report["status"] == "ok"
    assert report["missing_types"] == [] and report["extra_types"] == []
    assert report["responsibility"] == "none"
    assert "session_injection" not in report  # 正常状态不占 token


def test_l0_client_claiming_a_subset_still_reports_the_gap(spec):
    """指纹一致但少声明类型：证据优先于标签 —— 不能因为是 L0 就假装能力齐了。"""
    report = _report(spec, claims=_all_but(spec, "request"),
                     fingerprint=spec.fingerprint, version=spec.version)
    assert report["change_class"] == "L0"
    assert report["missing_types"] == ["request"]
    assert report["status"] == "adapter_stale"


def test_l1_extension_when_client_subset_is_unaffected(spec):
    result = spec.classify_change(client_fingerprint="sha256:deadbeef",
                                  claimed_types=["chat", "query", "answer"],
                                  client_version="4.1.0")
    assert result["change_class"] == "L1"
    assert any("扩展" in r or "子集" in r for r in result["reasons"])


def test_l2_breaking_change_lands_on_a_used_path(spec):
    # 4.2.0 客户端 + 使用 done（deliver 的别名）→ 命中 4.3.0 的 breaking 变更
    result = spec.classify_change(client_fingerprint="sha256:deadbeef",
                                  claimed_types=["task", "request", "done"],
                                  client_version="4.2.0")
    assert result["change_class"] == "L2"
    assert any("语义变更" in r for r in result["reasons"])


def test_l3_transport_or_endpoint_change(spec):
    result = spec.classify_change(client_fingerprint="sha256:deadbeef",
                                  claimed_types=["task"], client_version="2.9.0")
    assert result["change_class"] == "L3"
    assert any("传输" in r or "端点" in r for r in result["reasons"])


def test_unknown_claims_are_treated_conservatively(spec):
    result = spec.classify_change(client_fingerprint="sha256:deadbeef",
                                  claimed_types=None, client_version="4.1.0")
    assert result["change_class"] == "L2"


# ── 验收 3：change_class ↔ status 映射（四类各一例）──────────────
# 映射表只有一份，在真源 negotiation.change_class_status 里；下面四例是它
# 在真实差集上的端到端表现（定级 → 状态 → fix_hint 三者必须互相自洽）。

def test_the_mapping_table_covers_every_class_with_a_declared_status(spec):
    table = spec.change_class_status_map()
    assert set(table) == {"L0", "L1", "L2", "L3"}, table
    assert set(table.values()) <= set(spec.status_values()), table
    # 优先级表必须是取值域的一个排列（不许出现未声明的状态）
    assert sorted(spec.status_precedence()) == sorted(spec.status_values())


def test_acceptance3_l0_maps_to_ok(spec):
    report = _report(spec, claims=spec.message_type_names(),
                     fingerprint=spec.fingerprint, version=spec.version)
    assert (report["change_class"], report["status"]) == ("L0", "ok")


def test_acceptance3_l1_maps_to_adapter_stale(spec):
    """L1 = 扩展性差异（老路径可用）→ 降级续跑：既不是硬失败，也不是静默 ok。"""
    report = _report(spec, claims=spec.message_type_names(),
                     fingerprint="sha256:older", version="4.3.0")
    assert (report["change_class"], report["status"]) == ("L1", "adapter_stale")
    assert report["missing_types"] == [] and report["extra_types"] == []
    assert report["fix_hint"].strip()
    assert "session_injection" in report


def test_acceptance3_l1_with_missing_types_also_maps_to_adapter_stale(spec):
    """L1 且真的缺类型（4.3.0 之后无 breaking）→ 仍是降级续跑，缺什么就报什么。"""
    report = _report(spec, claims=_all_but(spec, "request"),
                     fingerprint="sha256:older", version="4.3.0")
    assert (report["change_class"], report["status"]) == ("L1", "adapter_stale")
    assert report["missing_types"] == ["request"]


def test_acceptance3_l2_maps_to_breaking(spec):
    """L2 = 语义变更落在已用路径（done → deliver）：能跑但可能算错 → 硬失败。"""
    report = _report(spec,
                     claims=["chat", "task", "request", "feedback", "reply", "done", "query", "answer"],
                     fingerprint="sha256:older", version="4.2.0")
    assert (report["change_class"], report["status"]) == ("L2", "breaking")
    assert report["responsibility"] == "adapter"
    assert "硬失败" in report["fix_hint"]


def test_acceptance3_l3_maps_to_breaking(spec):
    """L3 = 端点/传输结构变更（SSE → WS）：连不上或解析不了握手 → 强制兜底。"""
    report = _report(spec, claims=["task"], fingerprint="sha256:older", version="2.9.0")
    assert (report["change_class"], report["status"]) == ("L3", "breaking")
    assert "兜底" in report["fix_hint"]


def test_breaking_is_not_masked_by_blame_direction(spec):
    """破坏性优先于归因：即使同时多出类型，也不能把 L2/L3 降级成「服务端旧了」。"""
    status = spec.resolve_status(change_class="L2", missing=[], extra=["broadcast"])
    assert status == "breaking"
    # 反过来：无破坏性变更时，多出类型就是服务端该升级
    assert spec.resolve_status(change_class="L1", missing=[], extra=["broadcast"]) == "server_stale"


def test_status_vocabulary_has_exactly_one_definition(spec):
    """枚举只有一份（真源）；代码里的常量是镜像，服务端不得发出未声明的状态。"""
    assert [STATUS_OK, STATUS_ADAPTER_STALE, STATUS_SERVER_STALE, STATUS_BREAKING,
            STATUS_UNNEGOTIATED] == spec.status_values()

    combos = [(None, "", ""), ([], "sha256:x", "4.1.0"),
              (["task"], spec.fingerprint, spec.version),
              (spec.message_type_names(), spec.fingerprint, spec.version),
              (spec.message_type_names() + ["broadcast"], "sha256:x", "9.9.9")]
    for claims, fp, ver in combos:
        report = _report(spec, claims=claims, fingerprint=fp, version=ver)
        assert report["status"] in spec.status_values(), report

    # 废弃取值不得复活（产品代码里只允许真源那一份枚举）
    for name in ("protocol_spec.py", "server.py", "db.py"):
        with open(os.path.join(REPO_ROOT, name), encoding="utf-8") as f:
            assert '"differs"' not in f.read(), f"{name} 里残留了已废弃的状态取值"


def test_acceptance4_fix_hint_is_actionable_and_names_missing_types(spec):
    """fix_hint 要能直接展示给用户：非空，且点名缺失类型（不是「出错了」）。"""
    cases = [
        ("adapter_stale", dict(claims=_all_but(spec, "request"),
                               fingerprint="sha256:older", version="4.3.0")),
        ("breaking", dict(claims=["chat", "task", "request", "feedback", "reply",
                                  "done", "query", "answer"],
                          fingerprint="sha256:older", version="4.2.0")),
        ("breaking", dict(claims=["task"], fingerprint="sha256:older", version="2.9.0")),
        ("server_stale", dict(claims=spec.message_type_names() + ["broadcast"],
                              fingerprint="sha256:newer", version="9.9.9")),
    ]
    for expected, kw in cases:
        report = _report(spec, **kw)
        assert report["status"] == expected, report
        assert report["fix_hint"].strip(), f"{expected} 的 fix_hint 不能为空"
        for t in report["missing_types"]:
            assert t in report["fix_hint"], f"fix_hint 必须点名缺失类型 {t}：{report['fix_hint']}"
        assert report["session_injection"], "异常状态必须给会话注入行"

    ok = _report(spec, claims=spec.message_type_names(),
                 fingerprint=spec.fingerprint, version=spec.version)
    assert ok["status"] == "ok" and ok["fix_hint"] == "" and "session_injection" not in ok


def test_missing_types_are_computed_server_side(spec):
    claimed = ["chat", "task", "feedback", "reply", "query", "answer", "done"]
    report = spec.evaluate_client(claimed_types=claimed,
                                  contract_fingerprint="sha256:deadbeef",
                                  protocol_version="4.1.0")
    assert report["missing_types"] == ["deliver", "request"]
    assert report["extra_types"] == []
    # 缺了 breaking 类型（deliver/request）→ L2 → breaking（不是 adapter_stale）
    assert (report["change_class"], report["status"]) == ("L2", "breaking")
    assert report["responsibility"] == "adapter"
    assert "升级适配器" in report["fix_hint"]
    injection = report["session_injection"]
    assert injection.startswith("[flute-adapter] status=breaking")
    assert 'missing=["deliver", "request"]' in injection


def test_extra_types_point_the_responsibility_at_the_server(spec):
    """客户端自称支持但服务端没有 → 是**服务端旧了**，不能只怀疑客户端。"""
    claimed = spec.message_type_names() + ["broadcast"]
    report = spec.evaluate_client(claimed_types=claimed,
                                  contract_fingerprint="sha256:deadbeef",
                                  protocol_version="9.9.9")
    assert report["extra_types"] == ["broadcast"]
    assert report["status"] == "server_stale"
    assert report["responsibility"] == "server"
    assert "服务端旧了" in report["fix_hint"]
    assert 'extra=["broadcast"]' in report["session_injection"]


def test_session_injection_counts_undeliverable(spec):
    report = spec.evaluate_client(
        claimed_types=["task"], contract_fingerprint="sha256:x", protocol_version="4.1.0",
        undeliverable={"feedback": 2, "request": 1},
    )
    assert report["undeliverable"] == {"feedback": 2, "request": 1}
    assert "undeliverable=3" in report["session_injection"]


# ═══════════════════════════════════════════════════════════════
#  ⑥ 投递能力预检（纯逻辑部分；HTTP 路径见 test_delivery_precheck.py）
# ═══════════════════════════════════════════════════════════════

def test_precheck_unnegotiated_is_tolerant(spec):
    """老客户端不握手 → 不知道能力 → 宽容（旧行为，不报错）。"""
    decision = spec.precheck_delivery("request", None)
    assert decision == {"decision": "unnegotiated", "deliverable": True, "account": False}


def test_precheck_declared_and_supported_is_normal(spec):
    decision = spec.precheck_delivery("request", ["task", "request"])
    assert decision["deliverable"] is True and decision["account"] is False


def test_precheck_strict_type_is_refused(spec):
    decision = spec.precheck_delivery("request", ["task", "feedback"])
    assert decision["decision"] == "refused_strict"
    assert decision["deliverable"] is False


def test_precheck_legacy_type_is_tolerated_but_accounted(spec):
    decision = spec.precheck_delivery("feedback", ["task", "chat"])
    assert decision["decision"] == "tolerated_legacy"
    assert decision["deliverable"] is True
    assert decision["account"] is True


def test_strict_set_comes_from_the_spec(spec):
    assert [t["name"] for t in spec.message_types if t.get("tolerance") == "strict"] == \
        ["request", "deliver"]
    assert spec.is_strict("request") and spec.is_strict("deliver")
    assert not spec.is_strict("feedback") and not spec.is_strict("done")


def test_undeliverable_reason_names_the_direction(spec):
    reason = spec.undeliverable_reason(msg_type="request", recipient="牧羊人",
                                       adapter_version="1.0.0",
                                       missing_types=["deliver", "request"])
    assert "对方收不到" in reason
    assert "牧羊人" in reason and "request" in reason
    assert "1.0.0" in reason


# ═══════════════════════════════════════════════════════════════
#  ⑦ 握手帧归一化（对客户端宽容）
# ═══════════════════════════════════════════════════════════════

def test_normalize_hello_ack_accepts_nested_and_flat():
    nested = {"event": "hello_ack", "data": {
        "adapter_name": "hermes", "adapter_version": "1.2.0",
        "protocol_version": "4.3.0", "contract_fingerprint": "sha256:aa",
        "claimed_types": ["task", "task", "chat"],
    }}
    flat = {"adapter_name": "hermes", "adapter_version": "1.2.0",
            "protocol_version": "4.3.0", "contract_fingerprint": "sha256:aa",
            "claimed_types": "task,chat"}
    for frame in (nested, flat):
        ack = normalize_hello_ack(frame)
        assert ack["adapter_name"] == "hermes"
        assert ack["claimed_types"] == ["chat", "task"]
    # 非握手帧 → None
    assert normalize_hello_ack({"event": "connected"}) is None
    assert normalize_hello_ack({"id": 1, "type": "task"}) is None
    assert normalize_hello_ack("not a dict") is None


def test_normalize_hello_ack_without_claims_reports_none():
    ack = normalize_hello_ack({"event": "hello_ack", "data": {"adapter_name": "x"}})
    assert ack["claimed_types"] is None


# ═══════════════════════════════════════════════════════════════
#  ⑧ 诊断：按版本回算缺失类型 + 精确定位手工修改点
# ═══════════════════════════════════════════════════════════════

def test_diagnose_by_version_returns_missing_cases_and_fix_options(spec):
    payload = spec.diagnose(adapter="hermes", version="4.1.0", roots=["/nonexistent-root"])
    assert payload["missing_types"] == ["deliver", "request"]
    assert payload["conformance_cases"], "必须带上相关 conformance 用例"
    for case in payload["conformance_cases"]:
        assert set(case["types"]) & {"deliver", "request"}
    kinds = [o["kind"] for o in payload["fix_options"]]
    assert "upgrade" in kinds and "manual" in kinds and "fallback" in kinds
    upgrade = next(o for o in payload["fix_options"] if o["kind"] == "upgrade")
    assert upgrade["min_version"] == "1.2.0"
    assert "1.2.0" in upgrade["text"]


def test_diagnose_locates_the_whitelist_line(spec, tmp_path):
    adapter_dir = tmp_path / "adapters"
    adapter_dir.mkdir()
    path = adapter_dir / "flute_adapter.py"
    path.write_text(
        "import os\n"
        "\n"
        "_FLUTE_TYPES = frozenset({\n"
        '    "task", "feedback",\n'
        "})\n",
        encoding="utf-8",
    )
    locations = spec.resolve_whitelist_locations("hermes", roots=[str(adapter_dir)])
    assert len(locations) == 1
    assert locations[0]["file"] == str(path)
    assert locations[0]["line"] == 3
    assert "_FLUTE_TYPES" in locations[0]["marker"]

    payload = spec.diagnose(adapter="hermes", version="4.1.0", roots=[str(adapter_dir)])
    manual = [o for o in payload["fix_options"] if o["kind"] == "manual"]
    assert manual, payload["fix_options"]
    assert manual[0]["file"] == str(path)
    assert manual[0]["line"] == 3
    assert "request" in manual[0]["text"] and "deliver" in manual[0]["text"]


def test_diagnose_with_explicit_claims_beats_version_guessing(spec):
    payload = spec.diagnose(adapter="hermes", version="4.3.0",
                            claimed_types=["task", "chat"], roots=[])
    assert payload["basis"] == "claimed_types"
    assert payload["missing_types"] == sorted(
        set(spec.message_type_names()) - {"task", "chat"}
    )


def test_diagnose_without_missing_types_has_no_fix_options(spec):
    payload = spec.diagnose(adapter="hermes", version=spec.version,
                            claimed_types=spec.message_type_names(), roots=[])
    assert payload["missing_types"] == []
    assert payload["fix_options"] == []


def test_diagnose_unknown_adapter_still_gives_upgrade_option(spec):
    payload = spec.diagnose(adapter="nobody", version="4.1.0", roots=[])
    assert payload["adapter_known"] is False
    assert payload["missing_types"] == ["deliver", "request"]
    assert any(o["kind"] == "upgrade" for o in payload["fix_options"])


# ═══════════════════════════════════════════════════════════════
#  ⑨ 真源与协议文档一致（回归：8 类型语义不变）
# ═══════════════════════════════════════════════════════════════

def test_spec_covers_the_documented_type_set(spec):
    doc_types = ["task", "request", "feedback", "reply", "deliver", "query", "answer", "chat"]
    names = set(spec.message_type_names())
    for t in doc_types:
        assert t in names
    assert spec.alias_map == {"done": "deliver"}      # done 只是别名，不是新类型
    assert spec.openers == ["task", "request", "query"]
    assert spec.bypass == ["chat"]
    assert spec.feedback_limit == 3
    assert spec.transitions["answer"] == [] and spec.transitions["deliver"] == []
    assert spec.is_allowed("task", "deliver") and spec.is_allowed("task", "done")
    assert not spec.is_allowed("answer", "feedback")
    assert spec.is_allowed(None, "request") and not spec.is_allowed(None, "deliver")


def test_spec_rejection_messages_match_the_documented_wording(spec):
    """拒绝文案是给发送方模型看的「话」——真源化后必须一字不差。"""
    assert "新对话只能用 task(协作)" in spec.opener_rejection()
    assert spec.rejection_for("task") == "收到任务后请用 feedback(有疑问) 或 deliver(交付结果，含失败) 回复"
    assert spec.rejection_for("feedback") == "收到反馈后请用 reply 明确回答"
    assert spec.rejection_for("answer") == "咨询对话已通过 answer 关闭"
    assert spec.rejection_for("unknown") == "对话状态未知，无法继续"
    assert spec.feedback_limit_rejection() == "反馈已达上限(3次)，请基于已有信息用 deliver 提交"


def test_spec_is_reloadable_from_an_alternate_path(tmp_path):
    """真源换路径也能加载（测试/多实例场景）。"""
    alt = tmp_path / "protocol.yaml"
    with open(SPEC_PATH, encoding="utf-8") as f:
        alt.write_text(f.read(), encoding="utf-8")
    spec = ProtocolSpec(__import__("protocol_spec").load_raw_spec(str(alt)), path=str(alt))
    assert spec.fingerprint == get_spec().fingerprint
    assert spec.path == str(alt)
    reset_spec_cache()
