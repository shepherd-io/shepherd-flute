"""部署契约验收测试：反代模板 / 单一真源页面 / ONBOARDING 契约

三条交付物必须能「照着做就通」，所以断言都落在文件与真实脚本行为上，不 import
内部实现代替验证：

  1. `deploy/nginx/flute.conf.template` 覆盖每个必需 location，且只有占位符
     （真实域名 / 地址 / home 路径一出现就是泄漏）
  2. `deploy/README.md` 说明「每个 location 为什么必须存在」、26m 的来由、
     渲染命令与三条 smoke test
  3. `deploy/.env.example` 覆盖模板用到的每一个占位符
  4. `docs/ONBOARDING.md` 只讲 `flute_token_env` + `profile.env`，拆分
     `identity_already_claimed` 的两种情况，并把公网 `/join.md` 写成它的投影
  5. `deploy/sync-join-page.sh` / `check-join-page.sh` 可执行：一致时 0，
     改一个字节后非零
  6. CI workflow 渲染模板并跑 `nginx -t`（模板坏掉必须让 PR 红）
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DEPLOY = REPO_ROOT / "deploy"
TEMPLATE = DEPLOY / "nginx" / "flute.conf.template"
DEPLOY_README = DEPLOY / "README.md"
DEPLOY_ENV_EXAMPLE = DEPLOY / ".env.example"
SYNC_SCRIPT = DEPLOY / "sync-join-page.sh"
CHECK_SCRIPT = DEPLOY / "check-join-page.sh"
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "deploy-template.yml"
ONBOARDING = REPO_ROOT / "docs" / "ONBOARDING.md"
DOCS = REPO_ROOT / "docs"


def _read(path: Path) -> str:
    assert path.exists(), f"缺交付物 {path.relative_to(REPO_ROOT)}"
    return path.read_text(encoding="utf-8")


def _template_code() -> str:
    """模板去掉注释后的有效配置（注释里允许解释性文字）。"""
    lines = [
        line for line in _read(TEMPLATE).splitlines()
        if not line.strip().startswith("#")
    ]
    return "\n".join(lines)


def _template_placeholders() -> set[str]:
    return set(re.findall(r"\$\{([A-Z][A-Z0-9_]*)\}", _read(TEMPLATE)))


# ══════════════════════════════════════════════════════════════════
#  1. 反代模板：必需 location 与占位符
# ══════════════════════════════════════════════════════════════════

def test_template_exists_and_has_no_instance_values():
    text = _read(TEMPLATE)
    assert "listen 443 ssl;" in text
    assert "${TLS_CERT}" in text and "${TLS_KEY}" in text

    # 模板是产品契约：真实域名、IPv4、绝对 home 路径、字面 URL 一律不许出现，
    # 注释里也不给实例值（注释可以讲「为什么」，不能写「是哪台」）。
    assert not re.search(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", text), "模板里出现 IPv4"
    assert "example.com" not in text, "模板里出现真实域名"
    assert not re.search(r"/home/[A-Za-z0-9._-]+", text), "模板里出现绝对 home 路径"
    assert not re.search(r"https?://", text), "模板里出现字面 URL（应为 ${...} 占位）"


def test_template_has_both_websocket_entrances():
    code = _template_code()
    for entry in ("/api/v1/ws", "/ws"):
        assert f"location = {entry} {{" in code, f"缺 WS 入口 {entry}"

    # 两条入口各自都要有升级头与长超时（顺序无关，逐块判断）
    blocks = re.findall(r"location = /(?:api/v1/)?ws \{(.*?)\n    \}", code, re.DOTALL)
    assert len(blocks) == 2, f"WS 入口块数应为 2，实际 {len(blocks)}"
    for block in blocks:
        assert "proxy_http_version 1.1;" in block
        assert "proxy_set_header Upgrade $http_upgrade;" in block
        assert 'proxy_set_header Connection "upgrade";' in block
        assert "proxy_read_timeout 3600s;" in block
        assert "proxy_pass ${WS_UPSTREAM};" in block


def test_template_proxies_api_adapters_and_body_size():
    code = _template_code()
    assert "location /api/v1 {" in code
    assert "client_max_body_size ${MAX_BODY_SIZE};" in code
    # 304 是 #9 的核心：缺 /adapters/ 时 /adapters/index.json 直接 404
    assert "location /adapters/ {" in code
    assert "proxy_pass ${API_UPSTREAM};" in code


def test_template_restricts_registration_writes():
    code = _template_code()
    assert code.count("limit_except GET HEAD OPTIONS {") == 3, (
        "三个注册端点都要限制非读方法"
    )
    assert code.count("allow ${ADMIN_CIDR};") == 3
    assert code.count("deny all;") == 3
    for path in ("/api/v1/agents", "/api/v1/accounts", "/api/v1/tokens/generate"):
        assert f"location = {path} {{" in code, f"缺注册端点 {path}"


def test_template_maps_join_page():
    code = _template_code()
    assert "location = /join.md {" in code
    assert "alias ${JOIN_PAGE_PATH};" in code
    assert "default_type text/markdown;" in code


# ══════════════════════════════════════════════════════════════════
#  2. deploy/README.md：为什么必须存在 + 26m + smoke test
# ══════════════════════════════════════════════════════════════════

def test_deploy_readme_lists_every_location_with_a_reason():
    text = _read(DEPLOY_README)
    for path in ("/api/v1/ws", "/ws", "/api/v1", "/adapters/",
                 "/api/v1/agents", "/api/v1/accounts",
                 "/api/v1/tokens/generate", "/join.md"):
        assert path in text, f"README 未列出 location {path}"


def test_deploy_readme_states_body_size_and_render_command():
    text = _read(DEPLOY_README)
    assert "26m" in text
    assert "25 MB" in text or "25MB" in text, "要说明 25 MB 单文件上限的来由"
    assert "envsubst" in text
    assert "${MAX_BODY_SIZE}" in text


def test_deploy_readme_documents_three_smoke_tests():
    text = _read(DEPLOY_README)
    assert "/api/v1/onboarding" in text
    assert "/adapters/index.json" in text
    assert "/api/v1/files" in text
    assert "200" in text and "201" in text
    # README 里那条上传 smoke test 必须真的发 3 MB 以上的体：
    # 只比对字面数字会把「改成 3 KB 也照样绿」的错误锁进断言。
    match = re.search(r"head -c\s+(\d+)", text)
    assert match, "README 的 smoke test 没有指定上传体大小"
    assert int(match.group(1)) >= 3 * 1024 * 1024, (
        f"smoke test 体大小 {match.group(1)} 不足 3 MiB"
    )


def test_deploy_env_example_covers_every_placeholder():
    placeholders = _template_placeholders()
    assert placeholders == {
        "DOMAIN", "TLS_CERT", "TLS_KEY", "API_UPSTREAM", "WS_UPSTREAM",
        "MAX_BODY_SIZE", "ADMIN_CIDR", "JOIN_PAGE_PATH",
    }, f"模板占位符集合变了：{sorted(placeholders)}"

    text = _read(DEPLOY_ENV_EXAMPLE)
    for name in sorted(placeholders):
        assert re.search(rf"^{name}=.+$", text, re.MULTILINE), f"{name} 没有示例值"
    assert re.search(r"^MAX_BODY_SIZE=26m$", text, re.MULTILINE)
    assert "PRIVATE KEY" not in text
    assert not re.search(r"\bsk-[A-Za-z0-9]{8,}", text), "env 示例里不许有真 key"


# ══════════════════════════════════════════════════════════════════
#  3. ONBOARDING：凭据形态 / 失败分流 / 单页真源
# ══════════════════════════════════════════════════════════════════

def test_onboarding_documents_credential_env_form():
    text = _read(ONBOARDING)
    assert "flute_token_env" in text
    assert "profile.env" in text
    assert "600" in text
    assert "flute_token_env: FLUTE_TOKEN" in text
    assert "deprecation" in text.lower()


def test_onboarding_splits_identity_already_claimed():
    text = _read(ONBOARDING)
    assert "identity_already_claimed" in text
    assert "adoption_requires_admin" in text
    assert "adopted" in text
    assert "legacy_id" in text
    # 两种情况都要写清楚：账号在线 vs key 丢失
    assert "离线" in text
    assert "admin token" in text
    assert "localhost" in text, "接管 curl 要用回环地址，不写实例 IP"
    assert "201" in text
    # 可复制性：凭据来自 admin_token 变量，而不是文档里写死一个 token
    assert "admin_token" in text
    assert "Bearer $ADMIN" in text


def test_onboarding_documents_join_page_projection():
    text = _read(ONBOARDING)
    assert "/join.md" in text
    assert "docs/ONBOARDING.md" in text
    assert "sync-join-page.sh" in text
    assert "check-join-page.sh" in text
    assert "sha256" in text.lower()
    assert "1:1" in text


def test_no_plaintext_credential_assignment_in_docs():
    """`grep -r 'flute_token:' docs/` 必须零命中（含示例写法）。"""
    offenders = []
    for path in sorted(DOCS.glob("*.md")):
        text = path.read_text(encoding="utf-8")
        if re.search(r"flute_token\s*:", text):
            offenders.append(path.name)
    assert not offenders, f"这些文档里还有明文凭据写法：{offenders}"


# ══════════════════════════════════════════════════════════════════
#  4. 单页发布脚本：语法 + 真跑（一致 0 / 改一字节非零）
# ══════════════════════════════════════════════════════════════════

@pytest.mark.parametrize("script", [SYNC_SCRIPT, CHECK_SCRIPT])
def test_scripts_parse(script):
    result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert script.stat().st_mode & 0o111, f"{script.name} 应可执行"


def test_check_script_detects_drift(tmp_path):
    served = tmp_path / "join.md"
    sync = subprocess.run(["bash", str(SYNC_SCRIPT), str(served)],
                          capture_output=True, text=True)
    assert sync.returncode == 0, sync.stderr
    assert served.read_bytes() == ONBOARDING.read_bytes(), "sync 没把仓库文件复制过去"

    ok = subprocess.run(["bash", str(CHECK_SCRIPT), str(served)],
                        capture_output=True, text=True)
    assert ok.returncode == 0, ok.stderr
    assert "OK" in ok.stdout

    served.write_bytes(served.read_bytes() + b"drift\n")
    drifted = subprocess.run(["bash", str(CHECK_SCRIPT), str(served)],
                             capture_output=True, text=True)
    assert drifted.returncode == 1, drifted.stdout + drifted.stderr
    assert "RED" in drifted.stderr

    missing = subprocess.run(["bash", str(CHECK_SCRIPT), str(tmp_path / "absent.md")],
                             capture_output=True, text=True)
    assert missing.returncode == 2, "缺失页面要与「漂移」区分开"


def test_sync_script_is_idempotent(tmp_path):
    served = tmp_path / "nested" / "join.md"
    for _ in range(2):
        result = subprocess.run(["bash", str(SYNC_SCRIPT), str(served)],
                                capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
    assert served.read_bytes() == ONBOARDING.read_bytes()


# ══════════════════════════════════════════════════════════════════
#  5. CI：模板坏掉必须让 PR 红
# ══════════════════════════════════════════════════════════════════

def test_ci_renders_template_and_runs_nginx_t():
    text = _read(WORKFLOW)
    assert "pull_request:" in text
    assert "envsubst" in text
    assert "openssl req -x509" in text
    assert re.search(r"nginx -t\b", text), "CI 必须跑 nginx -t"
    # 显式占位符清单：裸 envsubst 会清掉 $http_upgrade
    for name in sorted(_template_placeholders()):
        assert f"${{{name}}}" in text, f"CI 渲染清单缺 {name}"
