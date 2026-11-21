"""身份重构验收 · Identity（真源 shepherd-flow/docs/design/account-identity.md）

本文件逐条对上卡片验收清单（1~9），全部**走真实 REST/CLI**，不 import 内部函数
（唯一例外：uid 生成器与迁移脚本是「纯函数/纯脚本」面，直接跑）。

  1. 不同主账号下的两个智能体用同一 handle 注册 ⇒ 第二个 409
  2. 两个智能体用同一 display_name 注册 ⇒ 都成功，uid 不同
  3. `to` 传 display_name 且重名 ⇒ 404，文案提示改用 uid/handle
  4. 旧 `shepherd:<profile>` 经别名可正常投递，响应回显 `resolved_target`
  5. 无凭据的公网请求 ⇒ 401；本机回环 ⇒ 仍可用
  6. `agent_keys` 表里查不到任何明文 key
  7. 生成 10 万个 uid：零重复、全部匹配 `^[0-9A-HJKMNP-TV-Z]{16}$`
  8. 迁移脚本连跑两次，结果一致（幂等）
  9. 存量测试全绿（在整仓 pytest 里体现）
"""

import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

import pytest

from conftest import ADMIN_TOKEN_FILE, REPO_ROOT, SERVER_PY, FluteClient, _free_port

MIGRATE = os.path.join(REPO_ROOT, "scripts", "migrate_identity.py")
UID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{16}$")


# ═══════════════════════════════════════════════════════════════
#  隔离实例（每个用例一台新服务：新库、随机端口、无延迟）
# ═══════════════════════════════════════════════════════════════

class Instance:
    def __init__(self, proc, client, base, data_dir):
        self.proc = proc
        self.client = client
        self.base = base
        self.data_dir = data_dir
        self.db_path = os.path.join(data_dir, "flute.db")
        with open(ADMIN_TOKEN_FILE) as fh:
            self.admin_token = fh.read().strip()

    def db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def _start(env_extra=None) -> Instance:
    data_dir = tempfile.mkdtemp(prefix="flute-identity-")
    http_port, ws_port = _free_port(), _free_port()
    env = dict(os.environ,
               FLUTE_DATA_DIR=data_dir,
               FLUTE_DELAY_SECONDS="0",
               FLUTE_ECHO_WINDOW="0",
               FLUTE_LOG_DEBUG="0")
    env.update(env_extra or {})
    log_path = os.path.join(data_dir, "server.log")
    log = open(log_path, "w")
    proc = subprocess.Popen(
        # 0.0.0.0：验收 5 需要一条**非回环**来源的请求
        [sys.executable, SERVER_PY, "--host", "0.0.0.0",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, text=True,
    )
    log.close()
    base = f"http://127.0.0.1:{http_port}"
    client = FluteClient(base)
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            with open(log_path) as fh:
                raise RuntimeError(f"server exited early ({proc.returncode}):\n{fh.read()}")
        try:
            if client.get("/agents")[0] == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:
        proc.terminate()
        raise RuntimeError("server not ready in 20s")
    return Instance(proc, client, base, data_dir)


@pytest.fixture
def inst():
    server = _start()
    yield server
    server.stop()


@pytest.fixture
def inst_with_invite():
    server = _start({"FLUTE_INVITE_CODE": "invite-abc-123"})
    yield server
    server.stop()


def _register(inst, handle, display_name, framework="shepherd", token=None):
    return inst.client.post(
        "/agents",
        {"handle": handle, "display_name": display_name, "framework": framework},
        token=token if token is not None else inst.admin_token,
    )


def _register_legacy(inst, agent_id, display_name, framework="shepherd"):
    return inst.client.post(
        "/agents",
        {"agent_id": agent_id, "display_name": display_name, "framework": framework},
        token=inst.admin_token,
    )


def _send(inst, body, token=None):
    return inst.client.post("/messages/to", body, token=token)


# ═══════════════════════════════════════════════════════════════
#  1 · handle 全局唯一（不是「主账号内唯一」）
# ═══════════════════════════════════════════════════════════════

def test_same_handle_under_different_owners_is_409(inst):
    """两个智能体（各自独立注册 = 不同主账号）用同一 handle ⇒ 第二个 409。"""
    s1, a = _register(inst, "muyangren", "牧羊人甲")
    assert s1 == 201, a
    s2, b = _register(inst, "muyangren", "牧羊人乙")
    assert s2 == 409, b
    assert "handle" in json.dumps(b, ensure_ascii=False)

    # 大小写不敏感输入：大小写变体也撞同一把 handle
    s3, c = _register(inst, "MuYangRen", "牧羊人丙")
    assert s3 == 409, c


# ═══════════════════════════════════════════════════════════════
#  2 · display_name 允许重名（两台机器都叫「牧羊人」是正常情况）
# ═══════════════════════════════════════════════════════════════

def test_same_display_name_registers_twice_with_distinct_uids(inst):
    s1, a = _register(inst, "muyangren-a", "牧羊人")
    s2, b = _register(inst, "muyangren-b", "牧羊人")
    assert (s1, s2) == (201, 201), (a, b)
    assert a["uid"] != b["uid"]
    assert UID_RE.match(a["uid"]) and UID_RE.match(b["uid"])
    assert a["handle"] == "muyangren-a" and b["handle"] == "muyangren-b"

    # 目录里两条同名记录都在
    status, listing = inst.client.get("/agents")
    assert status == 200
    same = [r for r in listing if r["display_name"] == "牧羊人"]
    assert len(same) == 2 and {r["uid"] for r in same} == {a["uid"], b["uid"]}


# ═══════════════════════════════════════════════════════════════
#  3 · 重名 display_name 不作地址（404 + 改口径提示）
# ═══════════════════════════════════════════════════════════════

def test_addressing_by_duplicated_display_name_is_404_with_hint(inst):
    _, a = _register(inst, "dup-a", "牧羊人")
    _, b = _register(inst, "dup-b", "牧羊人")
    status, data = _send(inst, {"from": a["uid"], "to": "牧羊人",
                                "content": "发给谁？", "type": "chat"})
    assert status == 404, data
    blob = json.dumps(data, ensure_ascii=False)
    assert "uid" in blob and "handle" in blob, f"文案必须提示改用 uid/handle：{data}"
    assert data.get("code") == "ambiguous_display_name"

    # 唯一 display_name 仍可作地址（存量兼容）；重复的不行
    _register(inst, "solo", "独苗")
    status, data = _send(inst, {"from": a["uid"], "to": "独苗",
                                "content": "只有你能收到", "type": "chat"})
    assert status == 201, data
    assert data["resolved_target"] != a["uid"]


# ═══════════════════════════════════════════════════════════════
#  4 · 存量 `shepherd:<profile>` 经别名可投递，响应回显 resolved_target
# ═══════════════════════════════════════════════════════════════

def test_legacy_agent_id_resolves_through_alias(inst):
    status, reg = _register_legacy(inst, "shepherd:laoyang", "老羊")
    assert status == 201, reg
    assert UID_RE.match(reg["uid"]), reg
    assert reg["handle"] == "shepherd-laoyang"

    _, sender = _register(inst, "newcomer", "新羊")
    status, data = _send(inst, {"from": sender["uid"], "to": "shepherd:laoyang",
                                "content": "老地址还能到吗", "type": "chat"})
    assert status == 201, data
    assert data["resolved_target"] == reg["uid"]
    assert data["resolved_target_handle"] == "shepherd-laoyang"

    # alias 表里能查到这条映射（历史 agent_id 全量登记）
    conn = inst.db()
    try:
        row = conn.execute("SELECT uid FROM agent_aliases WHERE alias = ?",
                           ("shepherd:laoyang",)).fetchone()
    finally:
        conn.close()
    assert row and row["uid"] == reg["uid"]


# ═══════════════════════════════════════════════════════════════
#  5 · 无凭据：公网 401 / 本机回环仍可用
# ═══════════════════════════════════════════════════════════════

def _non_loopback_ip():
    """拿一个本机的**非回环** IPv4（不真的发包，只让内核选出口地址）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        ip = sock.getsockname()[0]
    except OSError:
        return None
    finally:
        sock.close()
    return None if ip.startswith("127.") else ip


def test_unauthenticated_public_request_is_401_but_loopback_still_works(inst):
    _, a = _register(inst, "lo-a", "回环甲")
    _, b = _register(inst, "lo-b", "回环乙")

    # 回环 + 无凭据：兼容路径仍可用（存量客户端零变化）
    status, data = _send(inst, {"from": a["uid"], "to": b["uid"],
                                "content": "本机无凭据", "type": "chat"})
    assert status == 201, data
    assert data["sender_uid"] == a["uid"]

    ip = _non_loopback_ip()
    if not ip:
        pytest.skip("本机没有非回环 IPv4，无法模拟公网来源")
    port = int(inst.base.rsplit(":", 1)[1])
    public = FluteClient(f"http://{ip}:{port}")
    status, data = public.post("/messages/to", {"from": a["uid"], "to": b["uid"],
                                               "content": "公网无凭据", "type": "chat"})
    assert status == 401, data

    # 未知 sender（自行编一个）同样 401 —— 自动登记已移除，这是伪造口
    status, data = _send(inst, {"from": "shepherd:forged", "to": b["uid"],
                                "content": "我是谁", "type": "chat"})
    assert status == 401, data
    assert data.get("code") == "unknown_sender"

    conn = inst.db()
    try:
        forged = conn.execute(
            "SELECT 1 FROM flute_agents WHERE agent_id = ?", ("shepherd:forged",)).fetchone()
    finally:
        conn.close()
    assert forged is None, "未知 sender 不得再被自动登记"


def test_unauthenticated_request_behind_reverse_proxy_is_401(inst):
    """经反向代理进来的请求，源地址是回环也不算「本机」—— 否则 nginx 一挂等于门口没锁。"""
    _, a = _register(inst, "px-a", "代理甲")
    _, b = _register(inst, "px-b", "代理乙")
    body = {"from": a["uid"], "to": b["uid"], "content": "经代理无凭据", "type": "chat"}

    status, data = inst.client.post(
        "/messages/to", body, headers={"X-Real-IP": "203.0.113.7"})
    assert status == 401, data

    status, data = inst.client.post(
        "/messages/to", body, headers={"X-Forwarded-For": "203.0.113.7"})
    assert status == 401, data

    # 带凭据则照常放行（代理头不再影响授权判定）
    status, data = inst.client.post(
        "/messages/to", body, headers={"X-Real-IP": "203.0.113.7"},
        token=a["agent_key"])
    assert status == 201, data

    # 直连（无代理头）的兼容路径不受影响
    status, data = inst.client.post("/messages/to", body)
    assert status == 201, data


# ═══════════════════════════════════════════════════════════════
#  6 · 凭据只落哈希
# ═══════════════════════════════════════════════════════════════

def test_agent_keys_never_store_plaintext(inst):
    _, reg = _register(inst, "hash-only", "只存哈希")
    key = reg["agent_key"]
    assert key and key.startswith("flute_ak_")

    conn = inst.db()
    try:
        rows = conn.execute("SELECT uid, key_hash, label FROM agent_keys").fetchall()
        dump = "\n".join(str(tuple(r)) for r in rows)
        # 明文不得出现在任何一张表的任何一列（连 flute_agents 的占位凭据也不行）
        tables = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        leaks = []
        for table in tables:
            cols = [r[1] for r in conn.execute(f"PRAGMA table_info('{table}')").fetchall()]
            text_cols = "||'|'||".join(f"COALESCE({c},'')" for c in cols) or "''"
            for hit in conn.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE ({text_cols}) LIKE ?",
                    (f"%{key}%",)).fetchone():
                if hit:
                    leaks.append(table)
        assert not leaks, f"明文 key 出现在这些表里：{leaks}"
        assert rows and rows[0]["key_hash"] and rows[0]["key_hash"] != key
        assert len(rows[0]["key_hash"]) == 64 and "flute_ak_" not in dump
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
#  7 · uid 生成器：10 万个零重复、全匹配正则
# ═══════════════════════════════════════════════════════════════

def test_uid_generator_100k_unique_and_well_formed():
    sys.path.insert(0, REPO_ROOT)
    import identity  # noqa: E402 - 纯函数模块，无 IO

    n = 100_000
    uids = [identity.new_uid() for _ in range(n)]
    assert len(set(uids)) == n, "出现重复 uid"
    bad = [u for u in uids if not UID_RE.match(u)]
    assert not bad, f"{len(bad)} 个 uid 形状不合格，例如 {bad[:3]}"
    assert all(len(u) == 16 for u in uids)
    # 归一化：小写输入 ⇒ 大写；带连字符的展示形式**不是**合法输入（存储不带连字符）
    assert identity.normalize_uid(uids[0].lower()) == uids[0]
    assert identity.format_uid(uids[0]).replace("-", "") == uids[0]
    assert not identity.is_uid(identity.format_uid(uids[0]))


# ═══════════════════════════════════════════════════════════════
#  8 · 迁移脚本幂等（老库演练：UNIQUE display_name + 无 uid 列 ⇒ 两次同结果）
# ═══════════════════════════════════════════════════════════════

#: v5.0 **之前**的表形状（迁移用例的历史夹具，不是第二份真源）
LEGACY_DDL = """
CREATE TABLE flute_agents (
    agent_id     TEXT PRIMARY KEY,
    display_name TEXT NOT NULL UNIQUE,
    framework    TEXT,
    flute_token  TEXT NOT NULL UNIQUE,
    created_at   TEXT DEFAULT (datetime('now','localtime'))
);
CREATE TABLE flute_messages (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id      TEXT NOT NULL,
    sender          TEXT NOT NULL,
    content         TEXT NOT NULL,
    msg_type        TEXT DEFAULT 'text',
    story_id        TEXT,
    delivery_status TEXT DEFAULT 'pending',
    to_name         TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    origin          TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime'))
);
INSERT INTO flute_agents (agent_id, display_name, framework, flute_token) VALUES
    ('shepherd:muyangren', '牧羊人', 'shepherd', 'flute_aaaa'),
    ('hermes:legacy-peer',  '老客户端乙', 'hermes',   'flute_bbbb');
INSERT INTO flute_messages (channel_id, sender, content) VALUES
    ('dm:a:b', 'shepherd:muyangren', '历史消息不改写');
"""


def _run_migrate(db_path, *extra):
    proc = subprocess.run(
        [sys.executable, MIGRATE, "--db", db_path, *extra],
        cwd=REPO_ROOT, capture_output=True, text=True, timeout=120)
    return proc


def test_migration_script_is_idempotent(tmp_path):
    db_path = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(db_path)
    conn.executescript(LEGACY_DDL)
    conn.commit()
    # 老库的 UNIQUE display_name 确实存在（否则这个用例测不到重建）
    assert ("display_name",) in [
        tuple(r[2] for r in conn.execute(f"PRAGMA index_info('{i[1]}')"))
        for i in conn.execute("PRAGMA index_list('flute_agents')") if i[2]
    ]
    conn.close()

    first = _run_migrate(db_path, "--json")
    assert first.returncode == 0, first.stderr
    snap1 = json.loads(first.stdout)["after"]
    assert snap1["accounts"] == 2, snap1
    assert snap1["aliases"] == 2, snap1
    assert snap1["unmapped_agents"] == 0
    assert ["display_name"] not in snap1["flute_agents_unique"], "UNIQUE 必须被移除"
    assert {"sender_uid", "target_uid"} <= set(snap1["flute_messages_columns"])
    # 历史消息不回填：旧行 sender_uid 仍是空
    assert snap1["messages_with_sender_uid"] == 0

    second = _run_migrate(db_path, "--json")
    assert second.returncode == 0, second.stderr
    payload = json.loads(second.stdout)
    assert payload["after"] == snap1, "第二次运行改变了库 —— 不幂等"
    assert payload["after"]["accounts"] == 2

    # uid / 别名形状正确，且两个存量 id 各自映射到不同 uid
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        rows = {r["alias"]: r["uid"] for r in conn.execute(
            "SELECT alias, uid FROM agent_aliases").fetchall()}
        assert set(rows) == {"shepherd:muyangren", "hermes:legacy-peer"}
        assert all(UID_RE.match(u) for u in rows.values())
        assert len(set(rows.values())) == 2
        # 老 agent_id 仍然能被目录认出（agent_id 列没被改写）
        assert conn.execute("SELECT COUNT(*) FROM flute_agents").fetchone()[0] == 2
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
#  凭据轮换 / 改名 / 关系 / 凭据即发送方（真源 §六）
# ═══════════════════════════════════════════════════════════════

def test_key_rotation_invalidates_old_key_immediately(inst):
    _, reg = _register(inst, "rotator", "轮换者")
    old_key = reg["agent_key"]
    status, rotated = inst.client.post("/agents/self/keys", {}, token=old_key)
    assert status == 201, rotated
    new_key = rotated["agent_key"]
    assert new_key != old_key

    # 旧 key 立即失效：发一条就被 401 拦下
    status, data = _send(inst, {"to": reg["uid"], "content": "旧钥匙", "type": "chat"},
                         token=old_key)
    assert status == 401, data
    status, data = inst.client.post("/agents/self/keys", {}, token=old_key)
    assert status == 401, data

    conn = inst.db()
    try:
        n = conn.execute("SELECT COUNT(*) FROM agent_keys WHERE uid = ?",
                         (reg["uid"],)).fetchone()[0]
    finally:
        conn.close()
    assert n == 1, "轮换后该账号只应有一把 key（旧 key 已删）"

    # 新 key 可用
    _, peer = _register(inst, "peer-of-rotator", "轮换对端")
    status, data = _send(inst, {"to": peer["uid"], "content": "新钥匙", "type": "chat"},
                         token=new_key)
    assert status == 201, data
    assert data["sender_uid"] == reg["uid"]


def test_handle_rename_cools_down_and_old_handle_still_routes(inst):
    _, reg = _register(inst, "before-rename", "改名者")
    status, renamed = inst.client.post("/agents/self/handle",
                                       {"handle": "after-rename"}, token=reg["agent_key"])
    assert status == 200, renamed
    assert renamed["handle"] == "after-rename"
    assert renamed["uid"] == reg["uid"]

    # 30 天冷却内再改 ⇒ 429
    status, data = inst.client.post("/agents/self/handle",
                                    {"handle": "third-name"}, token=reg["agent_key"])
    assert status == 429, data

    # 旧 handle 仍可作为地址（进别名表），解析到同一个 uid
    _, peer = _register(inst, "rename-peer", "改名对端")
    status, data = _send(inst, {"to": "before-rename", "content": "老名字",
                                "type": "chat"}, token=peer["agent_key"])
    assert status == 201, data
    assert data["resolved_target"] == reg["uid"]

    # 新 handle 也可达
    status, data = _send(inst, {"to": "after-rename", "content": "新名字",
                                "type": "chat"}, token=peer["agent_key"])
    assert status == 201, data
    assert data["resolved_target"] == reg["uid"]


def test_relations_only_from_parent_and_reverse_is_forbidden(inst):
    _, parent = _register(inst, "owner-a", "主账号")
    _, child = _register(inst, "child-a", "子账号")
    _, stranger = _register(inst, "stranger-a", "旁人")

    status, data = inst.client.post(
        "/relations", {"child_uid": child["uid"], "relation": "member"},
        token=parent["agent_key"])
    assert status == 201, data
    assert data["parent_uid"] == parent["uid"]

    # 重复建 ⇒ 409（不静默覆盖）
    status, data = inst.client.post(
        "/relations", {"child_uid": child["uid"], "relation": "member"},
        token=parent["agent_key"])
    assert status == 409, data

    # 子账号反向建「自己做父」⇒ 403（成环）
    status, data = inst.client.post(
        "/relations", {"child_uid": parent["uid"], "relation": "owner"},
        token=child["agent_key"])
    assert status == 403, data

    # 子账号不能把 parent 挂到自己名下（换一种绕法）—— 同一条判据
    status, data = inst.client.post(
        "/relations", {"child_uid": parent["uid"], "relation": "delegate"},
        token=child["agent_key"])
    assert status == 403, data

    # 旁人建关系只能用**自己**当 parent：body 里塞 parent_uid 不起作用（凭据即 parent）。
    # 于是它建出的是一条**新的边**（stranger → child），不是「替 parent 建」。
    status, data = inst.client.post(
        "/relations", {"parent_uid": parent["uid"], "child_uid": child["uid"],
                       "relation": "owner"},
        token=stranger["agent_key"])
    assert status == 201, data
    assert data["parent_uid"] == stranger["uid"], "parent 必须取自凭据，不得取自 body"

    # 无凭据 ⇒ 401
    status, data = inst.client.post("/relations", {"child_uid": child["uid"]})
    assert status == 401, data


def test_invite_code_registers_but_cannot_claim_legacy_agent_id(inst_with_invite):
    status, reg = _register(inst_with_invite, "invited-one", "受邀者",
                            token="invite-abc-123")
    assert status == 201, reg
    assert reg["agent_key"].startswith("flute_ak_")

    # 错码 ⇒ 403
    status, data = _register(inst_with_invite, "invited-two", "受邀者2", token="wrong-code")
    assert status == 403, data

    # 邀请码不得走老路径（那等于可以冒充任何存量身份）
    status, data = inst_with_invite.client.post(
        "/agents", {"agent_id": "shepherd:impostor", "display_name": "冒名者"},
        token="invite-abc-123")
    assert status == 403, data


def test_directory_lookup_by_uid_and_handle(inst):
    _, reg = _register(inst, "lookup-me", "可查者", framework="hermes")
    status, by_uid = inst.client.get(f"/agents/{reg['uid']}")
    assert status == 200 and by_uid["uid"] == reg["uid"]
    assert by_uid["handle"] == "lookup-me"
    assert by_uid["framework"] == "hermes"
    assert by_uid["status"] == "active"
    assert "agent_key" not in by_uid, "目录不得回显凭据"

    status, by_handle = inst.client.get("/agents?handle=lookup-me")
    assert status == 200 and by_handle["uid"] == reg["uid"]

    status, _ = inst.client.get("/agents/ZZZZZZZZZZZZZZZZ")
    assert status == 404


def test_credential_wins_over_body_sender(inst):
    """有凭据时以凭据为发送方：body 里写别人不会改变「谁发的」。"""
    _, real = _register(inst, "real-sender", "真发送方")
    _, other = _register(inst, "other-sender", "被冒充者")
    status, data = _send(inst, {"from": other["uid"], "sender": other["uid"],
                                "to": other["uid"], "content": "冒充", "type": "chat"},
                         token=real["agent_key"])
    # 收件方 = 被冒充者，发送方 = 凭据持有者 ⇒ 不是自发
    assert status == 201, data
    assert data["sender_uid"] == real["uid"]
    assert data["resolved_target"] == other["uid"]

    conn = inst.db()
    try:
        row = conn.execute("SELECT sender, sender_uid, target_uid FROM flute_messages"
                           " ORDER BY id DESC LIMIT 1").fetchone()
    finally:
        conn.close()
    assert row["sender"] == real["uid"]
    assert row["sender_uid"] == real["uid"]
    assert row["target_uid"] == other["uid"]


# ═══════════════════════════════════════════════════════════════
#  10 · 注册「接管」语义：legacy_id 已存在 ⇒ 接管而不新建
#      （重复注册必须幂等，不许一个智能体两套身份）
# ═══════════════════════════════════════════════════════════════

def _count_accounts(inst) -> int:
    conn = inst.db()
    try:
        return int(conn.execute("SELECT COUNT(*) AS n FROM agent_accounts").fetchone()["n"])
    finally:
        conn.close()


def _key_count(inst, uid: str) -> int:
    conn = inst.db()
    try:
        return int(conn.execute("SELECT COUNT(*) AS n FROM agent_keys WHERE uid = ?",
                                (uid,)).fetchone()["n"])
    finally:
        conn.close()


def _adopt(inst, legacy_id, handle="", display_name="老羊", token=None):
    body = {"legacy_id": legacy_id, "display_name": display_name}
    if handle:
        body["handle"] = handle
    return inst.client.post("/agents", body, token=token)


def _backfill(inst, agent_id, display_name="老羊"):
    """复现服务启动时 `backfill_legacy_agents()` 的产物：账号 + 别名，**没有 key**。"""
    status, reg = _register_legacy(inst, agent_id, display_name)
    assert status == 201, reg
    assert _key_count(inst, reg["uid"]) == 0, "回填出来的账号不该自带 agent_key"
    return reg


def test_legacy_id_adoption_does_not_create_second_account(inst_with_invite):
    """回填账号 + 首次注册 ⇒ 接管：**账号总数不变**、uid 是回填那个、新 key 可用。"""
    legacy = _backfill(inst_with_invite, "shepherd:laoyang-adopt")
    before = _count_accounts(inst_with_invite)

    status, adopted = _adopt(inst_with_invite, "shepherd:laoyang-adopt",
                             handle="laoyang-adopt-a", token="invite-abc-123")
    assert status == 201, adopted
    assert adopted.get("adopted") is True, adopted
    assert adopted["uid"] == legacy["uid"], "接管必须复用既有 uid"
    assert adopted["handle"] == "shepherd-laoyang-adopt", "接管不改既有 handle"
    assert adopted["agent_key"].startswith("flute_ak_")
    assert _count_accounts(inst_with_invite) == before, "接管不得新增账号"

    # 接管后拿新 key 查目录 ⇒ 200
    status, me = inst_with_invite.client.get(f"/agents/{legacy['uid']}",
                                             token=adopted["agent_key"])
    assert status == 200, me
    assert me["uid"] == legacy["uid"] and me["handle"] == "shepherd-laoyang-adopt"

    # 旧 `shepherd:<profile>` 地址仍可达（别名不受接管影响）
    _, sender = _register(inst_with_invite, "adopt-peer", "邻居", token="invite-abc-123")
    status, data = _send(inst_with_invite,
                         {"to": "shepherd:laoyang-adopt", "content": "老地址",
                          "type": "chat"},
                         token=sender["agent_key"])
    assert status == 201, data
    assert data["resolved_target"] == legacy["uid"]


def test_second_adoption_of_claimed_identity_is_403(inst_with_invite):
    """同一 legacy_id 再接管一次（已有 key）⇒ 403，且**没有副作用**。"""
    legacy = _backfill(inst_with_invite, "shepherd:claimed")
    status, first = _adopt(inst_with_invite, "shepherd:claimed",
                           handle="claimed-a", token="invite-abc-123")
    assert status == 201, first

    status, data = _adopt(inst_with_invite, "shepherd:claimed",
                          handle="claimed-b", token="invite-abc-123")
    assert status == 403, data
    assert data["code"] == "identity_already_claimed"
    blob = json.dumps(data, ensure_ascii=False)
    assert "管理员" in blob and "凭据" in blob, f"文案要说清「接管需管理员」：{data}"

    # 被拒的接管没动过任何东西：账号数、凭据数不变，首把 key 仍可用
    assert _count_accounts(inst_with_invite) == 1
    assert _key_count(inst_with_invite, legacy["uid"]) == 1
    status, me = inst_with_invite.client.get(f"/agents/{legacy['uid']}",
                                             token=first["agent_key"])
    assert status == 200, me


def test_adoption_from_public_source_with_invite_only_is_403(inst_with_invite):
    """公网来源 + 仅邀请码 ⇒ 403（邀请码不能从外网接管别人的身份）。"""
    legacy = _backfill(inst_with_invite, "shepherd:publichost")

    ip = _non_loopback_ip()
    if not ip:
        pytest.skip("本机没有非回环 IPv4，无法模拟公网来源")
    port = int(inst_with_invite.base.rsplit(":", 1)[1])
    public = FluteClient(f"http://{ip}:{port}")
    status, data = public.post(
        "/agents",
        {"legacy_id": "shepherd:publichost", "handle": "publichost-a",
         "display_name": "公网羊"},
        token="invite-abc-123")
    assert status == 403, data
    assert data["code"] == "adoption_requires_admin"
    assert _key_count(inst_with_invite, legacy["uid"]) == 0, "被拒的接管不得签发凭据"


def test_legacy_id_with_foreign_handle_prefix_is_400(inst_with_invite):
    """拿 `shepherd:muyangren` 却要 `other-agent-a` ⇒ 400（身份混淆守卫）。"""
    status, data = _adopt(inst_with_invite, "shepherd:muyangren",
                          handle="other-agent-a", token="invite-abc-123")
    assert status == 400, data
    blob = json.dumps(data, ensure_ascii=False)
    assert "other-agent-a" in blob and "muyangren" in blob, blob
    assert _count_accounts(inst_with_invite) == 0, "400 不该留下任何账号"


def test_legacy_id_without_backfill_account_creates_normally(inst_with_invite):
    """没有回填账号 ⇒ 走原有新建路径，响应里没有 `adopted`。"""
    before = _count_accounts(inst_with_invite)
    status, reg = _adopt(inst_with_invite, "shepherd:brand-new", handle="brand-new-a",
                         display_name="新羊", token="invite-abc-123")
    assert status == 201, reg
    assert "adopted" not in reg, f"新建路径不该带 adopted：{reg}"
    assert reg["handle"] == "brand-new-a"
    assert _count_accounts(inst_with_invite) == before + 1


def test_admin_can_adopt_claimed_identity_and_old_key_dies(inst_with_invite):
    """已签过 key 的身份：邀请码 403，管理员接管放行且旧 key 立即失效。"""
    legacy = _backfill(inst_with_invite, "shepherd:admin-takeover")
    status, first = _adopt(inst_with_invite, "shepherd:admin-takeover",
                           handle="admin-takeover-a", token="invite-abc-123")
    assert status == 201, first
    old_key = first["agent_key"]

    status, second = _adopt(inst_with_invite, "shepherd:admin-takeover",
                            display_name="老羊", token=inst_with_invite.admin_token)
    assert status == 201, second
    assert second["adopted"] is True and second["uid"] == legacy["uid"]
    assert second["agent_key"] != old_key
    assert _key_count(inst_with_invite, legacy["uid"]) == 1, "接管后只留一把 key"

    # 旧 key 立即失效
    _, peer = _register(inst_with_invite, "takeover-peer", "邻居", token="invite-abc-123")
    status, data = _send(inst_with_invite,
                         {"to": peer["uid"], "content": "旧钥匙", "type": "chat"},
                         token=old_key)
    assert status == 401, data

    # 新 key 可用
    status, me = inst_with_invite.client.get(f"/agents/{legacy['uid']}",
                                             token=second["agent_key"])
    assert status == 200, me
    assert _count_accounts(inst_with_invite) == 2, "管理员接管同样不许新建账号"



# ═══════════════════════════════════════════════════════════════
#  10 · 铸币归位：内核可以带号注册（统一 UID 设计 §3）
# ═══════════════════════════════════════════════════════════════

def _register_with_uid(inst, handle, display_name, uid, *, legacy_id=""):
    body = {"handle": handle, "display_name": display_name,
            "framework": "shepherd", "uid": uid}
    if legacy_id:
        body["legacy_id"] = legacy_id
    return inst.client.post("/agents", body, token=inst.admin_token)


def test_client_supplied_uid_is_used_verbatim(inst):
    """内核铸的号必须被原样采纳 —— 不接受「服务端再发一个」。"""
    minted = "0123456789ABCDEF"
    status, data = _register_with_uid(inst, "mint-a", "铸号甲", minted)
    assert status == 201, data
    assert data["uid"] == minted
    row = inst.db().execute(
        "SELECT uid, handle FROM accounts WHERE uid = ?", (minted,)).fetchone()
    assert row and row["handle"] == "mint-a"


def test_client_supplied_uid_taken_is_409(inst):
    minted = "0123456789ABCDEG"
    assert _register_with_uid(inst, "mint-b", "铸号乙", minted)[0] == 201
    status, data = _register_with_uid(inst, "mint-c", "铸号丙", minted)
    assert status == 409, data
    assert data.get("code") == "uid_taken"
    assert data.get("uid") == minted


def test_invalid_uid_shape_is_400(inst):
    status, data = _register_with_uid(inst, "mint-d", "铸号丁", "BAD-UID")
    assert status == 400, data


def test_adoption_keeps_existing_uid_and_reports_ignored_candidate(inst):
    """接管时以**既有账号**为准：客户端预铸的号作废，并显式回告。"""
    status, legacy = _register_legacy(inst, "shepherd:agent-z", "存量代理")
    assert status == 201, legacy
    status, data = _register_with_uid(
        inst, "shepherd-agent-z", "存量代理", "ZZZZZZZZZZZZZZZZ",
        legacy_id="shepherd:agent-z")
    assert status == 201, data
    assert data["uid"] == legacy["uid"]
    assert data.get("adopted") is True
    assert data.get("uid_proposed_ignored") == "ZZZZZZZZZZZZZZZZ"
    assert _count_accounts(inst) == 1, "接管不得新增账号"
