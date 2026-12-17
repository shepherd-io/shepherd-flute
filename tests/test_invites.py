"""一次性注册邀请（issue #14）验收测试。

覆盖：
1. `POST /api/v1/invites` 返回的 code 能走现有 `POST /api/v1/agents` 注册成功；
   明文只回一次（库里只存 sha256、日志不含明文）；第二次使用 403。
2. 并发两次注册同一个 code：只有一个成功。
3. 过期 / 已撤销 / 已使用 code 均拒绝；静态邀请码行为不变（可重复使用）。
4. `FLUTE_INVITE_ISSUER_TOKEN` 只能用于 `/api/v1/invites*`：
   未配置时 invite 路由 403；admin token 不能代签；签发凭据在其它路由被拒。
5. `ttl_minutes` 校验（1–1440，默认 15）；同一 `for_uid` 活跃未用上限 3。
6. 邀请码注册仍不能指定 `agent_id`（且被拒请求不烧码）。
7. 列表 / 撤销：元数据不含明文/哈希；撤销后不可用；已使用不可撤销。
8. 统一消费口覆盖 human 账号注册（第三个既有调用点）。
"""

import concurrent.futures
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (REPO_ROOT, os.path.join(REPO_ROOT, "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# conftest 提供隔离实例客户端 / 固定路径
from conftest import (  # noqa: E402
    ADMIN_TOKEN_FILE, SERVER_PY, FluteClient, _free_port,
)

ISSUER_TOKEN = "issuer-token-for-tests-2f1c9a"
STATIC_INVITE = "static-invite-for-tests"
FOR_UID = "0123456789ABCDEF"
FOR_UID_B = "FEDCBA9876543210"


class Instance:
    def __init__(self, proc, client, base, data_dir, log_path):
        self.proc = proc
        self.client = client
        self.base = base
        self.data_dir = data_dir
        self.db_path = os.path.join(data_dir, "flute.db")
        self.log_path = log_path
        with open(ADMIN_TOKEN_FILE, encoding="utf-8") as fh:
            self.admin_token = fh.read().strip()

    def db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def log_text(self) -> str:
        with open(self.log_path, encoding="utf-8", errors="replace") as fh:
            return fh.read()

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def _start(env_extra=None) -> Instance:
    data_dir = tempfile.mkdtemp(prefix="flute-invites-")
    http_port, ws_port = _free_port(), _free_port()
    env = dict(os.environ,
               FLUTE_DATA_DIR=data_dir,
               FLUTE_DELAY_SECONDS="0",
               FLUTE_ECHO_WINDOW="0",
               FLUTE_LOG_DEBUG="0")
    # 每个用例显式声明，避免宿主环境污染
    env.pop("FLUTE_INVITE_ISSUER_TOKEN", None)
    env.pop("FLUTE_INVITE_CODE", None)
    env.update(env_extra or {})
    log_path = os.path.join(data_dir, "server.log")
    log = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, text=True,
    )
    log.close()
    base = f"http://127.0.0.1:{http_port}"
    client = FluteClient(base)
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            with open(log_path, encoding="utf-8", errors="replace") as fh:
                raise RuntimeError(
                    f"server exited early ({proc.returncode}):\n{fh.read()}")
        try:
            if client.get("/health")[0] == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:
        proc.terminate()
        raise RuntimeError("server not ready in 20s")
    return Instance(proc, client, base, data_dir, log_path)


@pytest.fixture
def inst():
    server = _start({"FLUTE_INVITE_ISSUER_TOKEN": ISSUER_TOKEN})
    yield server
    server.stop()


@pytest.fixture
def inst_without_issuer():
    server = _start({"FLUTE_INVITE_CODE": STATIC_INVITE})
    yield server
    server.stop()


def _issue(inst, for_uid=FOR_UID, token=ISSUER_TOKEN, **extra):
    body = {"for_uid": for_uid}
    body.update(extra)
    return inst.client.post("/invites", body, token=token)


def _register(inst, handle, invite=None, token=None, **extra):
    body = {"handle": handle, "display_name": handle, "framework": "test"}
    if invite is not None:
        body["invite"] = invite
    body.update(extra)
    return inst.client.post("/agents", body, token=token)


def _invite_row(inst, invite_id):
    conn = inst.db()
    try:
        return conn.execute(
            "SELECT * FROM invites WHERE invite_id = ?", (invite_id,)
        ).fetchone()
    finally:
        conn.close()


def _parse_iso(text: str) -> datetime:
    assert text.endswith("Z"), text
    return datetime.fromisoformat(text[:-1] + "+00:00")


# ══════════════════════════════════════════════════════════════════
#  1 · 签发：明文只回一次；落库只存 hash；注册成功
# ══════════════════════════════════════════════════════════════════

def test_issue_then_register_consumes_once(inst):
    before = datetime.now(timezone.utc)
    status, issued = _issue(inst)
    after = datetime.now(timezone.utc)
    assert status == 201, issued
    assert set(issued) >= {"invite", "invite_id", "for_uid", "expires_at",
                           "single_use"}
    code = issued["invite"]
    assert code.startswith("xli_")
    assert issued["for_uid"] == FOR_UID
    assert issued["single_use"] is True
    assert issued["invite_id"]
    expires = _parse_iso(issued["expires_at"])
    assert before + timedelta(seconds=15 * 60 - 5) <= expires <= after + timedelta(seconds=15 * 60 + 5)

    row = _invite_row(inst, issued["invite_id"])
    assert row is not None
    # 库里只有 sha256，没有任何列保存明文
    row_dump = json.dumps(dict(row), ensure_ascii=False)
    assert code not in row_dump
    assert row["code_hash"] == hashlib.sha256(code.encode()).hexdigest()
    assert row["used_at"] is None
    assert row["for_uid"] == FOR_UID

    # 明文不出现在服务端日志
    time.sleep(0.1)
    assert code not in inst.log_text()

    status, reg = _register(inst, "invite-agent-one", invite=code)
    assert status == 201, reg
    assert reg["agent_key"].startswith("flute_ak_")

    row = _invite_row(inst, issued["invite_id"])
    assert row["used_at"] is not None
    assert row["used_by_uid"] == reg["uid"]

    # 第二次用同一个 code ⇒ 403
    status, again = _register(inst, "invite-agent-two", invite=code)
    assert status == 403, again


def test_issue_with_bearer_invite_registers(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    status, reg = _register(inst, "invite-bearer-one", token=issued["invite"])
    assert status == 201, reg


# ══════════════════════════════════════════════════════════════════
#  2 · 并发消费：恰好一个成功
# ══════════════════════════════════════════════════════════════════

def test_concurrent_registration_consumes_exactly_once(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    code = issued["invite"]
    workers = 4
    barrier = threading.Barrier(workers)

    def attempt(index):
        client = FluteClient(inst.base)
        barrier.wait()
        status, body = client.post("/agents", {
            "handle": f"invite-race-{index}",
            "display_name": f"race-{index}",
            "framework": "test",
            "invite": code,
        })
        return status, body

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(attempt, range(workers)))

    statuses = sorted(status for status, _ in results)
    assert statuses == [201, 403, 403, 403], results
    row = _invite_row(inst, issued["invite_id"])
    assert row["used_at"] is not None
    winner = next(body for status, body in results if status == 201)
    assert row["used_by_uid"] == winner["uid"]


# ══════════════════════════════════════════════════════════════════
#  3 · 过期 / 撤销 / 已使用 均拒绝；静态码不变
# ══════════════════════════════════════════════════════════════════

def test_expired_invite_is_rejected(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    conn = inst.db()
    try:
        conn.execute("UPDATE invites SET expires_at = ? WHERE invite_id = ?",
                     ("2000-01-01T00:00:00Z", issued["invite_id"]))
        conn.commit()
    finally:
        conn.close()
    status, body = _register(inst, "invite-expired-one", invite=issued["invite"])
    assert status == 403, body
    assert _invite_row(inst, issued["invite_id"])["used_at"] is None


def test_revoked_invite_is_rejected(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    status, revoked = inst.client.delete(
        f"/invites/{issued['invite_id']}", token=ISSUER_TOKEN)
    assert status == 200 and revoked["revoked"] is True, revoked
    status, body = _register(inst, "invite-revoked-one", invite=issued["invite"])
    assert status == 403, body

    # 重复撤销：幂等 200
    status, again = inst.client.delete(
        f"/invites/{issued['invite_id']}", token=ISSUER_TOKEN)
    assert status == 200 and again.get("already_revoked") is True, again


def test_static_invite_still_reusable(inst_without_issuer):
    for index in range(2):
        status, reg = _register(
            inst_without_issuer, f"static-agent-{index}", invite=STATIC_INVITE)
        assert status == 201, reg
    status, wrong = _register(
        inst_without_issuer, "static-agent-wrong", invite="wrong-static-code")
    assert status == 403, wrong
    # 静态码不写 invites 表
    conn = inst_without_issuer.db()
    try:
        count = conn.execute("SELECT COUNT(*) AS n FROM invites").fetchone()["n"]
    finally:
        conn.close()
    assert count == 0


# ══════════════════════════════════════════════════════════════════
#  4 · 签发凭据边界
# ══════════════════════════════════════════════════════════════════

def test_invite_routes_require_issuer_token_and_reject_admin(inst):
    body = {"for_uid": FOR_UID}
    for token in (None, inst.admin_token, "wrong-token"):
        status, data = inst.client.post("/invites", body, token=token)
        assert status == 403, (token, status, data)
    for token in (None, inst.admin_token, "wrong-token"):
        assert inst.client.get("/invites", token=token)[0] == 403
        assert inst.client.delete("/invites/inv_missing", token=token)[0] == 403


def test_unset_issuer_token_disables_invite_routes(inst_without_issuer):
    inst = inst_without_issuer
    status, _ = inst.client.post(
        "/invites", {"for_uid": FOR_UID}, token=inst.admin_token)
    assert status == 403
    assert inst.client.get("/invites", token=inst.admin_token)[0] == 403
    assert inst.client.delete(
        "/invites/inv_missing", token=inst.admin_token)[0] == 403
    # 既有 admin 注册仍正常
    status, reg = _register(inst, "admin-still-works", token=inst.admin_token)
    assert status == 201, reg


def test_issuer_token_is_rejected_off_invite_routes(inst):
    assert _register(inst, "issuer-off-route", token=ISSUER_TOKEN)[0] == 403
    assert inst.client.get("/agents", token=ISSUER_TOKEN)[0] == 403
    assert inst.client.get("/accounts", token=ISSUER_TOKEN)[0] == 403
    assert inst.client.get("/health", token=ISSUER_TOKEN)[0] == 403
    assert inst.client.post(
        "/tokens/generate", {"display_name": "x"}, token=ISSUER_TOKEN)[0] == 403
    # admin token 仍能正常注册
    status, reg = _register(inst, "admin-register-ok", token=inst.admin_token)
    assert status == 201, reg


# ══════════════════════════════════════════════════════════════════
#  5 · ttl 校验与 for_uid 上限
# ══════════════════════════════════════════════════════════════════

def test_ttl_validation_and_default(inst):
    for bad in (0, -1, 1441, "abc", True, 1.5):
        status, data = _issue(inst, ttl_minutes=bad)
        assert status == 400, (bad, status, data)
    status, ok = _issue(inst, ttl_minutes=1440)
    assert status == 201, ok
    expires = _parse_iso(ok["expires_at"])
    assert expires > datetime.now(timezone.utc)


def test_active_invite_cap_per_for_uid(inst):
    ids = []
    for _ in range(3):
        status, issued = _issue(inst)
        assert status == 201, issued
        ids.append(issued["invite_id"])
    status, over = _issue(inst)
    assert status == 429, over
    assert over.get("code") == "invite_limit_reached"

    # 撤销一枚后可再签
    assert inst.client.delete(f"/invites/{ids[0]}", token=ISSUER_TOKEN)[0] == 200
    status, issued = _issue(inst)
    assert status == 201, issued

    # 另一个 for_uid 有自己的额度
    status, other = _issue(inst, for_uid=FOR_UID_B)
    assert status == 201, other


# ══════════════════════════════════════════════════════════════════
#  6 · 邀请码不能指定 agent_id；被拒不烧码
# ══════════════════════════════════════════════════════════════════

def test_invite_cannot_claim_agent_id_and_is_not_burned(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    status, data = inst.client.post("/agents", {
        "agent_id": "generic:impostor",
        "display_name": "冒名者",
        "invite": issued["invite"],
    })
    assert status == 403, data
    row = _invite_row(inst, issued["invite_id"])
    assert row["used_at"] is None, "被拒的老路径请求不得烧掉邀请码"

    status, reg = _register(inst, "invite-after-reject", invite=issued["invite"])
    assert status == 201, reg


# ══════════════════════════════════════════════════════════════════
#  7 · 列表 / 撤销元数据
# ══════════════════════════════════════════════════════════════════

def test_list_metadata_never_exposes_plaintext_or_hash(inst):
    _, first = _issue(inst, note="for-a")
    _, second = _issue(inst)
    _, third = _issue(inst, for_uid=FOR_UID_B, note="for-b")
    status, reg = _register(inst, "invite-listed-one", invite=first["invite"])
    assert status == 201, reg
    assert inst.client.delete(
        f"/invites/{second['invite_id']}", token=ISSUER_TOKEN)[0] == 200

    status, rows = inst.client.get(
        f"/invites?for_uid={FOR_UID}", token=ISSUER_TOKEN)
    assert status == 200 and isinstance(rows, list), rows
    assert len(rows) == 2
    dumped = json.dumps(rows, ensure_ascii=False)
    for secret in (first["invite"], second["invite"], third["invite"]):
        assert secret not in dumped
    assert "code_hash" not in dumped
    by_id = {row["invite_id"]: row for row in rows}
    assert by_id[first["invite_id"]]["status"] == "used"
    assert by_id[first["invite_id"]]["used_by_uid"] == reg["uid"]
    assert by_id[second["invite_id"]]["status"] == "revoked"

    status, all_rows = inst.client.get("/invites", token=ISSUER_TOKEN)
    assert status == 200 and len(all_rows) == 3
    assert any(row["invite_id"] == third["invite_id"] for row in all_rows)


def test_revoke_rejects_used_invite_and_unknown_id(inst):
    _, issued = _issue(inst)
    status, reg = _register(inst, "invite-revoke-used", invite=issued["invite"])
    assert status == 201, reg
    status, data = inst.client.delete(
        f"/invites/{issued['invite_id']}", token=ISSUER_TOKEN)
    assert status == 409 and data.get("code") == "invite_already_used", data
    status, data = inst.client.delete(
        "/invites/inv_does_not_exist", token=ISSUER_TOKEN)
    assert status == 404, data


# ══════════════════════════════════════════════════════════════════
#  8 · 统一消费口覆盖 human 账号注册（既有第三处调用点）
# ══════════════════════════════════════════════════════════════════

def test_invite_can_authorize_human_account_registration_once(inst):
    status, issued = _issue(inst)
    assert status == 201, issued
    body = {
        "kind": "human",
        "uid": FOR_UID,
        "handle": "invite-human-one",
        "display_name": "受邀人类",
        "invite": issued["invite"],
    }
    status, account = inst.client.post("/accounts", body)
    assert status == 201, account
    assert account["uid"] == FOR_UID
    row = _invite_row(inst, issued["invite_id"])
    assert row["used_at"] is not None
    assert row["used_by_uid"] == FOR_UID

    # 同一个 code 再用到另一个 human 账号上 ⇒ 403
    body2 = {
        "kind": "human",
        "uid": FOR_UID_B,
        "handle": "invite-human-two",
        "display_name": "受邀人类二",
        "invite": issued["invite"],
    }
    status, data = inst.client.post("/accounts", body2)
    assert status == 403, data
