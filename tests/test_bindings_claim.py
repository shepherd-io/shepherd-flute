"""绑定表升级（claim / scope）验收测试。

要回答的问题：**同一个人在同一个渠道里的多级标识（union_id / open_id / username）
能不能各占一行、各归同一个 uid，而老库里的绑定一行不丢？**

钉住的规则：

1. 老表（`(channel, external_id)` 主键）升级后，主键变成 `(channel, claim, external_id)`，
   `claim` 按 `external_id` 形状回填，数据（uid / label / 时间戳 / 解绑状态）原样保留；
2. 升级幂等：第二次跑两项变更计数都是 0；
3. 新旧两种读法（带 claim / 不带 claim）解析到同一条绑定；
4. 改绑默认拒绝，只有显式 `allow_move=True` 才动；
5. 解析认不出 ⇒ None + 审计表记一行，同键反复出现只累加 hits（只记最强 claim）；
6. 一个 uid 可以挂多条 claim；解析按声明顺序（强 → 弱）命中即停；
7. 同一 external_id 在别的 claim 下指向别人 ⇒ 拒绝（人格分裂宁可报错）；
8. 迁移脚本 `--check` 只读并给出回填统计，`--apply` 在事务内执行且可重复。
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts                      # noqa: E402
import db as db_module               # noqa: E402
import identity_bindings as ib       # noqa: E402
import unified_model as um           # noqa: E402

MIGRATE_SCRIPT = os.path.join(REPO_ROOT, "scripts", "migrate_bindings_claim.py")

#: P2-B3 之前的绑定表（主键只有两列）——升级测试要真的从它出发
LEGACY_BINDINGS_DDL = """
CREATE TABLE account_bindings (
    channel     TEXT NOT NULL,
    external_id TEXT NOT NULL,
    uid         TEXT NOT NULL,
    label       TEXT NOT NULL DEFAULT '',
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    updated_at  TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    revoked_at  TEXT,
    PRIMARY KEY (channel, external_id)
);
CREATE INDEX idx_account_bindings_uid ON account_bindings(uid);
"""

LEGACY_CREATED_AT = "2026-01-02 03:04:05"


def _pk_columns(conn, table):
    rows = conn.execute(f"PRAGMA table_info('{table}')").fetchall()
    keyed = [r for r in rows if int(r[5] or 0) > 0]
    return [r[1] for r in sorted(keyed, key=lambda r: int(r[5]))]


def _columns(conn, table):
    return {r[1] for r in conn.execute(f"PRAGMA table_info('{table}')").fetchall()}


@pytest.fixture
def legacy_db(tmp_path, monkeypatch):
    """一个「P2-B3 之前」的库：老形状绑定表 + 4 条存量绑定 + 两个人格。"""
    path = str(tmp_path / "flute.db")
    monkeypatch.setattr(db_module, "DB_PATH", path)
    monkeypatch.setattr(db_module, "DB_DIR", str(tmp_path))
    with contextlib.redirect_stdout(io.StringIO()):
        db_module.ensure_schema()

    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    zhang = accounts.create_human_account(
        handle="zhangsan", display_name="张三", conn=conn)
    li = accounts.create_human_account(
        handle="lisi", display_name="李四", conn=conn)
    conn.commit()

    # 退化到升级前：两列主键、没有 claim/scope、没有审计表
    conn.execute("DROP INDEX IF EXISTS idx_account_bindings_ext")
    conn.execute("DROP TABLE account_bindings")
    conn.execute("DROP TABLE IF EXISTS identity_unresolved")
    conn.executescript(LEGACY_BINDINGS_DDL)
    conn.execute(
        "INSERT INTO account_bindings (channel, external_id, uid, label, created_at)"
        " VALUES ('feishu', 'on_tenant_1', ?, '租户号', ?)",
        (zhang["uid"], LEGACY_CREATED_AT))
    conn.execute(
        "INSERT INTO account_bindings (channel, external_id, uid, label, created_at)"
        " VALUES ('feishu', 'ou_app_1', ?, '应用号', ?)",
        (zhang["uid"], LEGACY_CREATED_AT))
    conn.execute(
        "INSERT INTO account_bindings (channel, external_id, uid, label, created_at)"
        " VALUES ('web', 'zhangsan', ?, '', ?)",
        (zhang["uid"], LEGACY_CREATED_AT))
    # 空 external_id ⇒ 形状判不出 claim（升级后留空，需要人工确认）
    conn.execute(
        "INSERT INTO account_bindings (channel, external_id, uid, label, created_at)"
        " VALUES ('web', '', ?, '判不出的老行', ?)",
        (li["uid"], LEGACY_CREATED_AT))
    conn.commit()
    yield path, conn, {"zhang": zhang["uid"], "li": li["uid"]}
    conn.close()


@pytest.fixture
def db_copy(legacy_db, tmp_path):
    """老库的一致性副本（sqlite backup API，连 WAL 里的数据一起搬）。"""
    path, _conn, uids = legacy_db
    copy_path = str(tmp_path / "flute-copy.db")
    src = sqlite3.connect(path)
    dst = sqlite3.connect(copy_path)
    with dst:
        src.backup(dst)
    dst.close()
    src.close()
    return copy_path, uids


def _run_script(*args):
    out = subprocess.run([sys.executable, MIGRATE_SCRIPT, *args],
                         capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stdout + out.stderr
    return out


def _upgrade(conn):
    with contextlib.redirect_stdout(io.StringIO()):
        report = um.ensure_unified_schema(conn)
    conn.commit()
    return report


# ══════════════════════════════════════════════════════════════════
#  1. 老表升级
# ══════════════════════════════════════════════════════════════════

def test_legacy_table_is_rekeyed_and_claims_backfilled(legacy_db):
    _path, conn, uids = legacy_db
    assert _pk_columns(conn, "account_bindings") == ["channel", "external_id"]

    report = _upgrade(conn)

    assert report["bindings_rekeyed"] == 4
    assert report["unresolved_created"] == 1
    cols = _columns(conn, "account_bindings")
    assert {"claim", "scope"} <= cols
    assert _pk_columns(conn, "account_bindings") == ["channel", "claim", "external_id"]

    rows = {r["external_id"]: dict(r) for r in conn.execute(
        "SELECT * FROM account_bindings").fetchall()}
    assert (rows["on_tenant_1"]["claim"], rows["on_tenant_1"]["scope"]) == (
        "union_id", "tenant")
    assert (rows["ou_app_1"]["claim"], rows["ou_app_1"]["scope"]) == (
        "open_id", "app")
    assert (rows["zhangsan"]["claim"], rows["zhangsan"]["scope"]) == (
        "username", "local")
    # 判不出 ⇒ 留空（不是猜一个 username）
    assert (rows[""]["claim"], rows[""]["scope"]) == ("", "")

    # 数据一行不丢：uid / label / 时间戳照旧
    assert rows["on_tenant_1"]["uid"] == uids["zhang"]
    assert rows["on_tenant_1"]["label"] == "租户号"
    assert rows["on_tenant_1"]["created_at"] == LEGACY_CREATED_AT
    assert rows[""]["uid"] == uids["li"]
    assert conn.execute("SELECT COUNT(*) FROM account_bindings").fetchone()[0] == 4


def test_upgrade_is_idempotent(legacy_db):
    _path, conn, _uids = legacy_db
    first = _upgrade(conn)
    assert first["bindings_rekeyed"] == 4 and first["unresolved_created"] == 1

    second = _upgrade(conn)
    assert second["bindings_rekeyed"] == 0
    assert second["unresolved_created"] == 0
    assert conn.execute("SELECT COUNT(*) FROM account_bindings").fetchone()[0] == 4


def test_upgraded_rows_resolve_through_old_and_new_read_paths(legacy_db):
    """`resolve` 不带 claim（老调用点的读法）与带 claim 都要解析到同一行。"""
    _path, conn, uids = legacy_db
    _upgrade(conn)

    old_way = ib.resolve(conn, "feishu", "on_tenant_1")
    new_way = ib.resolve(conn, "feishu", "on_tenant_1", claim="union_id")
    assert old_way["uid"] == new_way["uid"] == uids["zhang"]
    assert new_way["claim"] == "union_id"
    assert new_way["scope"] == "tenant"

    online = ib.resolve_identity(
        conn, "feishu", [("union_id", "on_tenant_1"), ("open_id", "ou_app_1")])
    assert online["uid"] == uids["zhang"]
    assert online["claim"] == "union_id"
    assert online["matched_by"] == "binding"
    conn.commit()


# ══════════════════════════════════════════════════════════════════
#  2. 绑 / 改绑 / 解绑
# ══════════════════════════════════════════════════════════════════

def test_bind_infers_claim_and_honours_explicit_scope(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)

    inferred = ib.bind(conn, "feishu", "ou_new", uids["zhang"])
    assert (inferred["claim"], inferred["scope"]) == ("open_id", "app")
    explicit = ib.bind(conn, "feishu", "on_new", uids["zhang"], claim="member_id")
    assert (explicit["claim"], explicit["scope"]) == ("member_id", "tenant")
    widened = ib.bind(conn, "web", "zhangsan2", uids["zhang"],
                      claim="login", scope="global")
    assert (widened["claim"], widened["scope"]) == ("login", "global")
    conn.commit()

    hit = ib.resolve(conn, "web", "zhangsan2", claim="login")
    assert hit["scope"] == "global"


def test_bind_rejects_unknown_scope_and_bad_claim(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)
    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "feishu", "ou_x", uids["zhang"], scope="galaxy")
    assert exc.value.code == "invalid_scope"
    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "feishu", "ou_x", uids["zhang"], claim="Open ID")
    assert exc.value.code == "invalid_claim"


def test_rebind_to_another_person_is_refused_unless_allow_move(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)
    ib.bind(conn, "feishu", "ou_move", uids["zhang"])
    conn.commit()

    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "feishu", "ou_move", uids["li"])
    assert exc.value.code == "already_bound"
    assert exc.value.status == 409

    moved = ib.bind(conn, "feishu", "ou_move", uids["li"], allow_move=True)
    assert moved["moved"] is True and moved["created"] is False
    conn.commit()
    assert ib.resolve(conn, "feishu", "ou_move")["uid"] == uids["li"]


def test_same_external_id_under_another_claim_is_a_conflict(legacy_db):
    """一串字符既是 web 用户名又是 local_id、却指向两个人 ⇒ 拒绝，不猜。"""
    _path, conn, uids = legacy_db
    _upgrade(conn)
    ib.bind(conn, "web", "shared-key", uids["zhang"])
    conn.commit()
    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "web", "shared-key", uids["li"], claim="local_id")
    assert exc.value.code == "claim_conflict"
    # 同一串字符指向同一个人 ⇒ 合法（多级标识本来就该能共用一个值）
    same = ib.bind(conn, "web", "shared-key", uids["zhang"], claim="local_id")
    assert same["claim"] == "local_id"


def test_unbind_is_soft_and_claim_scoped(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)
    ib.bind(conn, "feishu", "on_two", uids["zhang"], claim="union_id")
    ib.bind(conn, "feishu", "ou_two", uids["zhang"], claim="open_id")
    conn.commit()

    assert ib.unbind(conn, "feishu", "ou_two", claim="open_id") is True
    conn.commit()
    assert ib.resolve(conn, "feishu", "ou_two", claim="open_id") is None
    assert ib.resolve(conn, "feishu", "on_two", claim="union_id")["uid"] == uids["zhang"]
    revoked = [r for r in ib.for_uid(conn, uids["zhang"]) if r["revoked_at"]]
    assert len(revoked) == 1 and revoked[0]["claim"] == "open_id"

    # 不带 claim 的解绑 = 「这个人在这个渠道没了」：把该 external_id 的活行都解掉
    assert ib.unbind(conn, "feishu", "on_two") is True
    conn.commit()
    assert ib.resolve(conn, "feishu", "on_two") is None


# ══════════════════════════════════════════════════════════════════
#  3. 在线解析入口 + 未识别审计
# ══════════════════════════════════════════════════════════════════

def test_one_uid_many_claims_and_strength_order(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)
    ib.bind(conn, "feishu", "on_strong", uids["zhang"], claim="union_id")
    ib.bind(conn, "feishu", "ou_weak", uids["zhang"], claim="open_id")
    conn.commit()

    strongest = ib.resolve_identity(
        conn, "feishu", {"union_id": "on_strong", "open_id": "ou_weak"})
    assert (strongest["claim"], strongest["uid"]) == ("union_id", uids["zhang"])

    # 强标识未命中 ⇒ 落到弱标识；中间没命中**不算**未识别（不记审计）
    fallback = ib.resolve_identity(
        conn, "feishu", [("union_id", "on_unknown"), ("open_id", "ou_weak")])
    assert (fallback["claim"], fallback["uid"]) == ("open_id", uids["zhang"])
    assert ib.list_unresolved(conn) == []


def test_unresolved_audit_accumulates_on_one_row(legacy_db):
    _path, conn, _uids = legacy_db
    _upgrade(conn)

    claims = [("union_id", "on_ghost"), ("open_id", "ou_ghost")]
    assert ib.resolve_identity(conn, "feishu", claims) is None
    rows = ib.list_unresolved(conn)
    assert len(rows) == 1
    assert (rows[0]["channel"], rows[0]["claim"], rows[0]["external_id"]) == (
        "feishu", "union_id", "on_ghost")      # 只记最强 claim
    assert rows[0]["hits"] == 1

    assert ib.resolve_identity(conn, "feishu", claims) is None
    rows = ib.list_unresolved(conn)
    assert len(rows) == 1 and rows[0]["hits"] == 2
    assert conn.execute(
        "SELECT COUNT(*) FROM identity_unresolved").fetchone()[0] == 1

    # 补上绑定之后同一个 claim 就能解析（审计行保留，供事后核对）
    uid = conn.execute("SELECT uid FROM accounts LIMIT 1").fetchone()[0]
    ib.bind(conn, "feishu", "on_ghost", uid, claim="union_id")
    conn.commit()
    assert ib.resolve_identity(conn, "feishu", claims)["uid"] == uid


def test_audit_table_has_three_column_key(legacy_db):
    _path, conn, _uids = legacy_db
    _upgrade(conn)
    assert _pk_columns(conn, "identity_unresolved") == [
        "channel", "claim", "external_id"]


def test_resolve_refuses_to_guess_between_two_uids(legacy_db):
    _path, conn, uids = legacy_db
    _upgrade(conn)
    # 手工造出「同一串字符、两个 claim、两个 uid」的脏数据（升级前不可能，
    # 但升级后靠 claim 是可以存在的）—— 不带 claim 的查询必须拒绝猜
    conn.execute(
        "INSERT INTO account_bindings (channel, claim, scope, external_id, uid)"
        " VALUES ('web', 'username', 'local', 'dup', ?)", (uids["zhang"],))
    conn.execute(
        "INSERT INTO account_bindings (channel, claim, scope, external_id, uid)"
        " VALUES ('web', 'local_id', 'local', 'dup', ?)", (uids["li"],))
    conn.commit()
    with pytest.raises(ib.BindingError) as exc:
        ib.resolve(conn, "web", "dup")
    assert exc.value.code == "ambiguous"
    # 带 claim 就能精确问
    assert ib.resolve(conn, "web", "dup", claim="local_id")["uid"] == uids["li"]


# ══════════════════════════════════════════════════════════════════
#  4. 迁移脚本（库副本上演练）
# ══════════════════════════════════════════════════════════════════

def test_migration_script_check_is_read_only_and_reports_backfill(db_copy):
    copy_path, _uids = db_copy
    out = _run_script("--db", copy_path, "--check", "--json")
    report = json.loads(out.stdout)
    assert report["table_exists"] is True
    assert report["upgraded"] is False
    assert report["bindings"] == 4
    assert report["will_backfill"] == 3
    assert report["undecidable"] == 1
    assert report["unresolved_table"] is False

    # 一个字节都没写：主键形状、列、审计表都没变
    conn = sqlite3.connect(copy_path)
    try:
        assert _pk_columns(conn, "account_bindings") == ["channel", "external_id"]
        assert "claim" not in _columns(conn, "account_bindings")
        assert conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table'"
            " AND name='identity_unresolved'").fetchone()[0] == 0
    finally:
        conn.close()


def test_migration_script_apply_is_atomic_and_idempotent(db_copy):
    copy_path, uids = db_copy

    first = json.loads(_run_script("--db", copy_path, "--apply", "--json").stdout)
    assert first["bindings_rekeyed"] == 4
    assert first["unresolved_created"] == 1
    assert first["after"]["upgraded"] is True
    assert first["after"]["will_backfill"] == 0
    assert first["after"]["undecidable"] == 1

    conn = sqlite3.connect(copy_path)
    conn.row_factory = sqlite3.Row
    try:
        assert _pk_columns(conn, "account_bindings") == [
            "channel", "claim", "external_id"]
        assert ib.resolve(conn, "feishu", "on_tenant_1")["uid"] == uids["zhang"]
        assert ib.resolve(conn, "feishu", "on_tenant_1",
                          claim="union_id")["uid"] == uids["zhang"]
        assert ib.resolve(conn, "web", "zhangsan")["uid"] == uids["zhang"]
    finally:
        conn.close()

    second = json.loads(_run_script("--db", copy_path, "--apply", "--json").stdout)
    assert second["bindings_rekeyed"] == 0
    assert second["unresolved_created"] == 0
