"""统一通信模型（P0）验收测试

覆盖三层：

1. **纯原语** —— 会话 id 形状、参与者排序
2. **迁移** —— 存量库（账号 / 凭据 / dm 频道 / 各类消息）⇒ 统一模型，
   幂等（第二次逐项 0 变更）、seq 从 1 连续、无重复
3. **双写** —— 旧接口（`/messages/to`、`/channels/*/messages`）落库后，
   同一条消息在统一模型里能查到会话 + seq，**而旧列 / 旧响应一个字不变**

测试只需要标准库：迁移测试用隔离库文件，双写测试走上游 conftest 的真实 HTTP 实例。
"""

import contextlib
import io
import json
import os
import sqlite3
import subprocess
import sys

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts                      # noqa: E402
import db as db_module               # noqa: E402
import unified_model as um           # noqa: E402

VERIFY_SCRIPT = os.path.join(REPO_ROOT, "scripts", "verify_unified_model.py")
MIGRATE_SCRIPT = os.path.join(REPO_ROOT, "scripts", "migrate_unified_model.py")


# ══════════════════════════════════════════════════════════════════
#  隔离库 fixture（不碰默认库、不起服务）
# ══════════════════════════════════════════════════════════════════

@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    """建一个隔离库并把 `db` 模块指过去；返回 (path, conn)。"""
    path = str(tmp_path / "flute.db")
    monkeypatch.setattr(db_module, "DB_PATH", path)
    monkeypatch.setattr(db_module, "DB_DIR", str(tmp_path))
    with contextlib.redirect_stdout(io.StringIO()):
        db_module.ensure_schema()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    yield path, conn
    conn.close()


def _reset_unified_side(conn):
    """把库退化成「P0 之前」：统一模型侧清空，消息的 seq 抹掉。"""
    conn.execute("DELETE FROM device_cursors")
    conn.execute("DELETE FROM conversations")
    conn.execute("DELETE FROM credentials")
    conn.execute("DELETE FROM accounts")
    conn.execute("UPDATE flute_messages SET seq = NULL, unified_conv_id = ''")
    conn.commit()


def _seed_agents(conn, specs):
    """注册存量 agent（走老路径：agent_id + 别名 + agent_key）。返回 {agent_id: uid}。"""
    out = {}
    for agent_id, display_name in specs:
        account = accounts.ensure_account_for_legacy_agent(
            agent_id, display_name, "test", conn=conn)
        accounts.issue_agent_key(account["uid"], label="seed", conn=conn)
        out[agent_id] = account["uid"]
    conn.commit()
    return out


def _insert_message(conn, *, channel_id, sender, content, msg_type="chat",
                    conversation_id="", to_name="", sender_uid="", target_uid="",
                    created_at="2026-11-19 10:00:00"):
    cur = conn.execute(
        "INSERT INTO flute_messages (channel_id, sender, content, msg_type, story_id,"
        " conversation_id, to_name, origin, sender_uid, target_uid, created_at)"
        " VALUES (?, ?, ?, ?, '', ?, ?, '', ?, ?, ?)",
        (channel_id, sender, content, msg_type, conversation_id, to_name,
         sender_uid, target_uid, created_at))
    conn.commit()
    return cur.lastrowid


def _seqs_by_conversation(conn):
    rows = conn.execute(
        "SELECT unified_conv_id, seq FROM flute_messages"
        " WHERE seq IS NOT NULL ORDER BY unified_conv_id, seq").fetchall()
    grouped = {}
    for row in rows:
        grouped.setdefault(row["unified_conv_id"], []).append(row["seq"])
    return grouped


# ══════════════════════════════════════════════════════════════════
#  1. 原语
# ══════════════════════════════════════════════════════════════════

def test_conversation_id_shape():
    cid = um.new_conversation_id()
    assert cid.startswith("cv_")
    assert um.is_conversation_id(cid)
    assert not um.is_conversation_id("cv_short")
    assert not um.is_conversation_id("dm:a:b")
    assert um.is_conversation_id(um.LEGACY_CONVERSATION_ID)


def test_conversation_ids_are_unique():
    ids = {um.new_conversation_id() for _ in range(200)}
    assert len(ids) == 200


def test_sort_participants_is_order_insensitive():
    assert um.sort_participants("B", "A") == ("A", "B")
    assert um.sort_participants("A", "B") == ("A", "B")


def test_dm_peer_ids_accepts_both_legacy_shapes():
    assert um.dm_peer_ids("dm:test:a:test:b") == ["test:a", "test:b"]
    assert um.dm_peer_ids("dm:fw1:name1:fw2:name2") == ["fw1:name1", "fw2:name2"]
    assert um.dm_peer_ids("ch:lobby") == []


# ══════════════════════════════════════════════════════════════════
#  2. 迁移
# ══════════════════════════════════════════════════════════════════

def test_migration_backfills_accounts_credentials_and_pairs(isolated_db):
    path, conn = isolated_db
    uids = _seed_agents(conn, [("p0:a", "存A"), ("p0:b", "存B"), ("p0:c", "存C")])
    _reset_unified_side(conn)

    # 三种历史形状：带 uid 的新消息 / 只有 agent_id 的老消息 / 5 段老频道名
    _insert_message(conn, channel_id="dm:p0:a:p0:b", sender="p0:a", content="uid 形状",
                    conversation_id="conv_old1", to_name="存B",
                    sender_uid=uids["p0:a"], target_uid=uids["p0:b"])
    _insert_message(conn, channel_id="dm:p0:a:p0:b", sender="p0:a", content="老 agent_id",
                    conversation_id="conv_old2", to_name="存B")
    _insert_message(conn, channel_id="dm:fw:p0:a:fw:p0:b", sender="p0:a", content="5 段",
                    conversation_id="conv_old3", to_name="存B")
    # 没有参与者对的：频道广播 / 收件方解析不到
    _insert_message(conn, channel_id="ch:lobby", sender="p0:a", content="广播",
                    conversation_id="conv_old4")
    _insert_message(conn, channel_id="dm:p0:a:p0:ghost", sender="p0:a", content="幽灵",
                    conversation_id="conv_old5", to_name="查无此人")

    report = um.ensure_unified_schema(conn)
    conn.commit()

    assert report["accounts_migrated"] == len(uids)
    assert report["credentials_migrated"] == len(uids)
    assert report["messages_sequenced"] == 5

    # 账号镜像：kind='agent'，handle / display_name 一致
    for agent_id, uid in uids.items():
        row = conn.execute("SELECT * FROM accounts WHERE uid = ?", (uid,)).fetchone()
        legacy = conn.execute("SELECT * FROM agent_accounts WHERE uid = ?", (uid,)).fetchone()
        assert row["kind"] == "agent"
        assert row["handle"] == legacy["handle"]
        assert row["display_name"] == legacy["display_name"]

    # 凭据镜像：哈希逐把一致
    missing = conn.execute(
        "SELECT k.key_hash FROM agent_keys k LEFT JOIN credentials c"
        " ON c.secret_hash = k.key_hash AND c.cred_type = 'agent_key'"
        " WHERE c.secret_hash IS NULL").fetchall()
    assert missing == []

    # 三条 dm 消息落进同一个（排序后的）参与者对会话
    dm_convs = conn.execute(
        "SELECT conversation_id, participant_lo, participant_hi FROM conversations"
        " WHERE participant_lo = ? AND participant_hi = ?",
        um.sort_participants(uids["p0:a"], uids["p0:b"])).fetchall()
    assert len(dm_convs) == 1
    dm_conv = dm_convs[0]
    assert dm_conv["participant_lo"] < dm_conv["participant_hi"]
    assert um.is_conversation_id(dm_conv["conversation_id"])

    dm_seqs = [r["seq"] for r in conn.execute(
        "SELECT seq FROM flute_messages WHERE unified_conv_id = ? ORDER BY seq",
        (dm_conv["conversation_id"],)).fetchall()]
    assert dm_seqs == [1, 2, 3], dm_seqs

    # 无参与者对的两条 ⇒ cv_legacy，seq 从 1 起
    legacy = conn.execute(
        "SELECT seq FROM flute_messages WHERE unified_conv_id = ? ORDER BY seq",
        (um.LEGACY_CONVERSATION_ID,)).fetchall()
    assert [r["seq"] for r in legacy] == [1, 2]

    # 会话分配器与消息侧一致
    assert conn.execute(
        "SELECT last_seq FROM conversations WHERE conversation_id = ?",
        (dm_conv["conversation_id"],)).fetchone()["last_seq"] == 3


def test_migration_is_idempotent_second_run_zero_changes(isolated_db):
    path, conn = isolated_db
    uids = _seed_agents(conn, [("idem:a", "幂A"), ("idem:b", "幂B")])
    _reset_unified_side(conn)
    _insert_message(conn, channel_id="dm:idem:a:idem:b", sender="idem:a",
                    content="一", conversation_id="conv_x", to_name="幂B",
                    sender_uid=uids["idem:a"], target_uid=uids["idem:b"])

    first = um.ensure_unified_schema(conn)
    conn.commit()
    assert all(first[k] > 0 for k in
               ("accounts_migrated", "credentials_migrated", "messages_sequenced")), first

    second = um.ensure_unified_schema(conn)
    conn.commit()
    assert second == {"accounts_migrated": 0, "credentials_migrated": 0,
                      "conversations_created": 0, "messages_sequenced": 0,
                      "last_seq_repaired": 0, "device_cursors_upgraded": 0,
                      "bindings_rekeyed": 0, "unresolved_created": 0}, second

    # 迁移脚本本身也要幂等（快照差值逐项为 0）
    runs = []
    for _ in range(2):
        out = subprocess.run(
            [sys.executable, MIGRATE_SCRIPT, "--db", path, "--json"],
            capture_output=True, text=True, timeout=120)
        assert out.returncode == 0, out.stderr
        runs.append(json.loads(out.stdout))
    assert all(v == 0 for v in runs[0]["delta"].values()), runs[0]["delta"]
    assert all(v == 0 for v in runs[1]["delta"].values()), runs[1]["delta"]


def test_migration_never_rewrites_assigned_seq(isolated_db):
    """已分配的 seq 不重算（回滚/重跑不会把 seq 改小 —— 「无回退」）。"""
    path, conn = isolated_db
    uids = _seed_agents(conn, [("keep:a", "留A"), ("keep:b", "留B")])
    _reset_unified_side(conn)
    msg_a = _insert_message(conn, channel_id="dm:keep:a:keep:b", sender="keep:a",
                            content="一", conversation_id="conv_1", to_name="留B",
                            sender_uid=uids["keep:a"], target_uid=uids["keep:b"])
    um.ensure_unified_schema(conn)
    conn.commit()
    before = conn.execute("SELECT seq, unified_conv_id FROM flute_messages WHERE id = ?",
                          (msg_a,)).fetchone()

    # 手工把 seq 抹成 NULL 会让它被重新分配；但已分配的行重跑迁移必须原样
    report = um.ensure_unified_schema(conn)
    conn.commit()
    after = conn.execute("SELECT seq, unified_conv_id FROM flute_messages WHERE id = ?",
                         (msg_a,)).fetchone()
    assert (after["seq"], after["unified_conv_id"]) == (before["seq"], before["unified_conv_id"])
    assert report["messages_sequenced"] == 0


def test_migration_seq_is_continuous_per_conversation(isolated_db):
    path, conn = isolated_db
    uids = _seed_agents(conn, [("seq:a", "序A"), ("seq:b", "序B")])
    _reset_unified_side(conn)
    for i in range(25):
        sender, target = ("seq:a", "seq:b") if i % 2 == 0 else ("seq:b", "seq:a")
        _insert_message(conn, channel_id="dm:seq:a:seq:b", sender=sender,
                        content=f"第{i}条", conversation_id=f"conv_{i // 3}",
                        to_name="序B" if sender == "seq:a" else "序A",
                        sender_uid=uids[sender], target_uid=uids[target])
    um.ensure_unified_schema(conn)
    conn.commit()
    grouped = _seqs_by_conversation(conn)
    assert len(grouped) == 1, grouped
    (seqs,) = grouped.values()
    assert seqs == list(range(1, 26))


def test_unique_pair_and_seq_constraints(isolated_db):
    path, conn = isolated_db
    conn.execute(
        "INSERT INTO conversations (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES ('cv_A', 'u1', 'u2', 'u1')")
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO conversations (conversation_id, participant_lo, participant_hi,"
            " created_by) VALUES ('cv_B', 'u1', 'u2', 'u1')")
    conn.rollback()

    # (unified_conv_id, seq) 唯一
    conn.execute(
        "INSERT INTO flute_messages (channel_id, sender, content, msg_type,"
        " unified_conv_id, seq) VALUES ('dm:u1:u2', 'u1', 'x', 'chat', 'cv_A', 1)")
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO flute_messages (channel_id, sender, content, msg_type,"
            " unified_conv_id, seq) VALUES ('dm:u1:u2', 'u2', 'y', 'chat', 'cv_A', 1)")
    conn.rollback()


def test_verify_script_reports_zero_diff_after_migration(isolated_db):
    path, conn = isolated_db
    uids = _seed_agents(conn, [("vf:a", "验A"), ("vf:b", "验B")])
    _reset_unified_side(conn)
    for i in range(7):
        _insert_message(conn, channel_id="dm:vf:a:vf:b", sender="vf:a",
                        content=f"m{i}", conversation_id=f"conv_{i}",
                        to_name="验B", sender_uid=uids["vf:a"], target_uid=uids["vf:b"])
    _insert_message(conn, channel_id="ch:room", sender="vf:a", content="广播",
                    conversation_id="conv_ch")
    assert subprocess.run([sys.executable, MIGRATE_SCRIPT, "--db", path],
                          capture_output=True, text=True, timeout=120).returncode == 0

    out = subprocess.run([sys.executable, VERIFY_SCRIPT, "--db", path, "--json"],
                         capture_output=True, text=True, timeout=120)
    report = json.loads(out.stdout)
    assert out.returncode == 0, out.stdout + out.stderr
    assert report["ok"] is True
    assert report["messages_total"] == 8
    assert report["messages_linked"] == 8
    assert report["problems"]["messages_unlinked"] == []
    assert report["problems"]["seq_gaps"] == []
    assert report["problems"]["conversation_drift"] == []


def test_verify_script_detects_a_missing_link(isolated_db):
    """对账脚本必须能抓到差异（否则「零差异」是空转的绿）。"""
    path, conn = isolated_db
    uids = _seed_agents(conn, [("bad:a", "坏A"), ("bad:b", "坏B")])
    _reset_unified_side(conn)
    msg = _insert_message(conn, channel_id="dm:bad:a:bad:b", sender="bad:a", content="一",
                          conversation_id="conv_bad", to_name="坏B",
                          sender_uid=uids["bad:a"], target_uid=uids["bad:b"])
    um.ensure_unified_schema(conn)
    conn.commit()
    conn.execute("UPDATE flute_messages SET seq = NULL WHERE id = ?", (msg,))
    conn.commit()

    out = subprocess.run([sys.executable, VERIFY_SCRIPT, "--db", path, "--json"],
                         capture_output=True, text=True, timeout=120)
    report = json.loads(out.stdout)
    assert out.returncode == 1
    assert report["ok"] is False
    assert report["problems"]["messages_unlinked"] == [msg]


def test_device_cursor_is_monotonic_and_cascades(isolated_db):
    path, conn = isolated_db
    conn.execute(
        "INSERT INTO conversations (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES ('cv_C', 'u1', 'u2', 'u1')")
    conn.commit()
    got = um.upsert_device_cursor(conn, "dev-1", "cv_C", last_seq=5, last_read_seq=3,
                                  uid="u1")
    conn.commit()
    assert got == {"uid": "u1", "device_id": "dev-1", "conversation_id": "cv_C",
                   "last_seq": 5, "last_read_seq": 3}
    # 游标只升不降
    got = um.upsert_device_cursor(conn, "dev-1", "cv_C", last_seq=2, last_read_seq=1,
                                  uid="u1")
    conn.commit()
    assert (got["last_seq"], got["last_read_seq"]) == (5, 3)
    # 会话删除 ⇒ 游标级联删除（FK 生效才有这个性质）
    conn.execute("DELETE FROM conversations WHERE conversation_id = 'cv_C'")
    conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM device_cursors").fetchone()[0] == 0


def test_same_device_id_across_accounts_does_not_share_cursor(isolated_db):
    """device_id 是客户端自命名 —— 两个账号撞名时，游标必须各归各的。"""
    _path, conn = isolated_db
    conn.execute(
        "INSERT INTO conversations (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES ('cv_D', 'u1', 'u2', 'u1')")
    conn.commit()
    um.upsert_device_cursor(conn, "web-1", "cv_D", last_seq=9, uid="u1")
    um.upsert_device_cursor(conn, "web-1", "cv_D", last_seq=2, uid="u2")
    conn.commit()
    assert um.upsert_device_cursor(conn, "web-1", "cv_D", uid="u1")["last_seq"] == 9
    assert um.upsert_device_cursor(conn, "web-1", "cv_D", uid="u2")["last_seq"] == 2
    assert conn.execute(
        "SELECT COUNT(*) FROM device_cursors WHERE device_id = 'web-1'"
    ).fetchone()[0] == 2


def test_old_device_cursors_table_is_upgraded_and_attributed(isolated_db):
    """老库升级：加 uid 列、重建主键，存量行按 `legacy-<agent_id>` 反查归属。"""
    _path, conn = isolated_db
    conn.executescript(
        """
        DROP TABLE device_cursors;
        CREATE TABLE device_cursors (
            device_id TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            last_seq INTEGER NOT NULL DEFAULT 0,
            last_read_seq INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL DEFAULT (datetime('now','localtime')),
            PRIMARY KEY (device_id, conversation_id)
        );
        """
    )
    conn.execute(
        "INSERT INTO conversations (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES ('cv_E', 'u1', 'u2', 'u1')")
    conn.execute("INSERT INTO agent_aliases (alias, uid) VALUES ('shepherd:agent-x', 'U1')")
    conn.execute(
        "INSERT INTO device_cursors (device_id, conversation_id, last_seq)"
        " VALUES ('legacy-shepherd:agent-x', 'cv_E', 7)")
    conn.commit()

    report = um.ensure_unified_schema(conn)
    assert report["device_cursors_upgraded"] == 1
    row = conn.execute(
        "SELECT uid, device_id, last_seq FROM device_cursors").fetchone()
    assert (row["uid"], row["device_id"], row["last_seq"]) == (
        "U1", "legacy-shepherd:agent-x", 7)
    # 幂等：再跑一次不再迁移
    assert um.ensure_unified_schema(conn)["device_cursors_upgraded"] == 0


# ══════════════════════════════════════════════════════════════════
#  3. 双写（真实 HTTP 实例，旧接口行为不变）
# ══════════════════════════════════════════════════════════════════

def _register(client, admin_token, agent_id, display_name):
    status, body = client.register(agent_id, display_name, "test", admin_token)
    assert status in (201, 409), (status, body)
    return body


def _uid_of(db, agent_id):
    row = db.execute(
        "SELECT a.uid FROM agent_aliases l JOIN agent_accounts a ON a.uid = l.uid"
        " WHERE l.alias = ?", (agent_id,)).fetchone()
    assert row is not None, f"{agent_id} 没有 uid 映射"
    return row["uid"]


def test_point_to_point_send_is_mirrored_without_changing_the_response(
        flute, client, db, admin_token):
    _register(client, admin_token, "dual:a", "双A")
    _register(client, admin_token, "dual:b", "双B")
    uid_a, uid_b = _uid_of(db, "dual:a"), _uid_of(db, "dual:b")

    status, body = client.send("dual:a", "dual:b", "第一条", "chat")
    assert status == 201, body
    # 旧响应形状不变：不泄漏新模型字段
    assert "seq" not in body
    assert "unified_conv_id" not in body
    assert set(body) >= {"message_id", "status", "recipient", "resolved_target",
                         "conversation_id", "dm"}

    row = db.execute("SELECT * FROM flute_messages WHERE id = ?",
                     (body["message_id"],)).fetchone()
    assert row["seq"] == 1
    assert um.is_conversation_id(row["unified_conv_id"])
    # 旧列不动：A2A 状态机的会话键仍是响应里那个（chat 类型不建状态行，
    # 所以这里比的是「响应 ↔ 库里」而不是「状态表里有没有」）
    assert row["conversation_id"] == body["conversation_id"]
    assert row["unified_conv_id"] != row["conversation_id"]

    conv = db.execute("SELECT * FROM conversations WHERE conversation_id = ?",
                      (row["unified_conv_id"],)).fetchone()
    assert (conv["participant_lo"], conv["participant_hi"]) == um.sort_participants(uid_a, uid_b)
    assert conv["last_seq"] == 1

    # 反向发一条：同一对 ⇒ **同一条会话**，seq 追加
    status, reply = client.send("dual:b", "dual:a", "回一条", "chat")
    assert status == 201
    reply_row = db.execute("SELECT * FROM flute_messages WHERE id = ?",
                           (reply["message_id"],)).fetchone()
    assert reply_row["unified_conv_id"] == row["unified_conv_id"]
    assert reply_row["seq"] == 2
    assert db.execute("SELECT last_seq FROM conversations WHERE conversation_id = ?",
                      (row["unified_conv_id"],)).fetchone()["last_seq"] == 2


def test_channel_send_is_mirrored_into_legacy_bucket(flute, client, db, admin_token):
    _register(client, admin_token, "bcast:a", "播A")
    status, body = client.post("/channels/ch:lobby/messages",
                               {"sender": "bcast:a", "content": "广播一条", "type": "chat"})
    assert status == 201, body
    row = db.execute("SELECT * FROM flute_messages WHERE id = ?",
                     (body["id"],)).fetchone()
    assert row["unified_conv_id"] == um.LEGACY_CONVERSATION_ID
    assert row["seq"] is not None


def test_dual_write_is_idempotent_for_the_same_message(isolated_db):
    """同一条已落库消息重复镜像 ⇒ 返回同一 seq，不再分配（幂等键是 msg_id）。"""
    path, conn = isolated_db
    uids = _seed_agents(conn, [("mir:a", "镜A"), ("mir:b", "镜B")])
    _reset_unified_side(conn)
    msg = _insert_message(conn, channel_id="dm:mir:a:mir:b", sender="mir:a", content="一",
                          conversation_id="conv_mir", to_name="镜B",
                          sender_uid=uids["mir:a"], target_uid=uids["mir:b"])

    first = um.mirror_message(conn, message_id=msg, sender_uid=uids["mir:a"],
                              target_uid=uids["mir:b"], channel_id="dm:mir:a:mir:b")
    conn.commit()
    second = um.mirror_message(conn, message_id=msg, sender_uid=uids["mir:a"],
                               target_uid=uids["mir:b"], channel_id="dm:mir:a:mir:b")
    conn.commit()

    assert first == second == {"conversation_id": first["conversation_id"], "seq": 1}
    assert conn.execute("SELECT last_seq FROM conversations WHERE conversation_id = ?",
                        (first["conversation_id"],)).fetchone()["last_seq"] == 1


def test_dm_peer_ids_human_uid_shape():
    """4 段 dm:<framework>:<name>:<uid> —— 人类 uid 是单段，不能被拆成 framework:name。"""
    from unified_model import dm_peer_ids

    assert dm_peer_ids("dm:framework:agent-a:ABCD1234EFGH5678") == [
        "framework:agent-a", "ABCD1234EFGH5678",
    ]
    assert dm_peer_ids("dm:hermes:a:hermes:b") == ["hermes:a", "hermes:b"]
    assert dm_peer_ids("dm:a:b") == ["a", "b"]
