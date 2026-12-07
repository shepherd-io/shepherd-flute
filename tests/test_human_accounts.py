"""B1 人类客户端 · human 账号 + device_key + 智能体目录
================================================================================

真源：`shepherd-flow/docs/design/web-chat-multi-agent.md` §6 B1。

三条验收（本文件逐条跑真实 HTTP，不绕开服务端）：

1. `POST /api/v1/accounts` 支持 `kind='human'`：**必须带内核铸的 uid**，形状非法
   400；该 uid 已存在 ⇒ **幂等接管**（不新建第二行）。
2. `device_key`（人类凭据）：签发一次性回明文、库里只落哈希、带有效期、可吊销；
   用它 `POST /api/v1/messages` 时 **`sender_uid` 就是该 uid**（不是 admin、不是用户名）。
3. `GET /api/v1/agents` 只列活 agent（uid / handle / display_name / online），
   人不是联系人。

人 = `accounts.kind='human'` + `credentials.cred_type='device_key'`；
**不**进 `agent_accounts` / `flute_agents`（人没有传输面的 `agent_id`）。
"""

import os
import sqlite3
import sys
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import identity          # noqa: E402

#: 验收点名的那个号：内核身份账本里 `mumuian` 的 uid（16 位 Crockford Base32）
HUMAN_UID = "K8PMERMPYZXYYW9S"
HUMAN_HANDLE = "mumuian"
HUMAN_DISPLAY = "牧羊人"


def _new_msg_id() -> str:
    return "HUM" + uuid.uuid4().hex.upper()[:22]


def _count(db, sql, params=()):
    return db.execute(sql, params).fetchone()[0]


def _agent_uid(client, agent_id="test:a") -> str:
    """conftest 已注册的对端 agent 的 uid（按传输面 agent_id 找）。"""
    status, rows = client.get("/agents")
    assert status == 200, rows
    for row in rows:
        if row.get("agent_id") == agent_id:
            assert row.get("uid"), f"{agent_id} 缺身份层 uid（半迁移？）：{row}"
            return row["uid"]
    raise AssertionError(f"{agent_id} 不在智能体目录里：{rows}")


@pytest.fixture
def human(client, admin_token, db):
    """给 `K8PM…` 建一个 human 账号；用例结束把账号与凭据清干净（用例互相独立）。"""
    status, body = client.post(
        "/accounts",
        {"kind": "human", "uid": HUMAN_UID, "handle": HUMAN_HANDLE,
         "display_name": HUMAN_DISPLAY},
        token=admin_token,
    )
    assert status == 201, body
    yield body
    db.execute("DELETE FROM credentials WHERE uid = ?", (HUMAN_UID,))
    db.execute("DELETE FROM accounts WHERE uid = ?", (HUMAN_UID,))
    db.commit()


def _issue_key(client, admin_token, uid=HUMAN_UID, **extra):
    body = {"label": "web"}
    body.update(extra)
    return client.post(f"/accounts/{uid}/device-keys", body, token=admin_token)


def _send_as(client, key, to, content=None):
    return client.post("/messages", {
        "to": to, "msg_id": _new_msg_id(), "msg_type": "chat",
        "content": content or "来自人类客户端",
    }, token=key)


# ══════════════════════════════════════════════════════════════════
#  ① human 账号：建 / 幂等接管 / uid 形状
# ══════════════════════════════════════════════════════════════════

def test_human_account_is_a_projection_of_the_kernel_uid(client, admin_token, human, db):
    """人的 uid 由内核铸：牧笛只把它投影进 `accounts`，不伪造传输面目录。"""
    assert human["uid"] == HUMAN_UID
    assert human["handle"] == HUMAN_HANDLE
    assert human["kind"] == "human" and human["status"] == "active"
    assert human["adopted"] is False
    assert "agent_key" not in human, "人拿的是 device_key，不该发 agent_key"

    row = db.execute("SELECT * FROM accounts WHERE uid = ?", (HUMAN_UID,)).fetchone()
    assert row is not None and row["kind"] == "human"
    # 人没有人造 agent_id：两张智能体目录都不该有这一行
    assert _count(db, "SELECT COUNT(*) FROM flute_agents WHERE agent_id = ?",
                  (HUMAN_UID,)) == 0
    assert _count(db, "SELECT COUNT(*) FROM agent_accounts WHERE uid = ?",
                  (HUMAN_UID,)) == 0


def test_same_uid_registers_idempotently_without_a_second_row(client, admin_token, human, db):
    """同一个 uid 再注册 ⇒ 幂等接管：200 + adopted，库里仍然只有一行。"""
    status, again = client.post(
        "/accounts",
        {"kind": "human", "uid": HUMAN_UID, "handle": HUMAN_HANDLE,
         "display_name": HUMAN_DISPLAY},
        token=admin_token,
    )
    assert status == 200, again
    assert again["adopted"] is True and again["uid"] == HUMAN_UID
    assert _count(db, "SELECT COUNT(*) FROM accounts WHERE uid = ?", (HUMAN_UID,)) == 1

    # 候选值与既有不一致 ⇒ 以既有账号为准，并显式回告（不静默改人家的名字）
    status, other = client.post(
        "/accounts",
        {"kind": "human", "uid": HUMAN_UID, "handle": "someone-else",
         "display_name": "另一个人"},
        token=admin_token,
    )
    assert status == 200, other
    assert other["adopted"] is True
    assert other["handle"] == HUMAN_HANDLE and other["display_name"] == HUMAN_DISPLAY
    assert other["handle_ignored"] == "someone-else"
    assert other["display_name_ignored"] == "另一个人"
    assert _count(db, "SELECT COUNT(*) FROM accounts WHERE uid = ?", (HUMAN_UID,)) == 1


def test_human_registration_rejects_a_malformed_uid(client, admin_token, db):
    """uid 形状非法 ⇒ 400（不是「查不到」，是「根本不像一个 uid」）。"""
    status, body = client.post(
        "/accounts",
        {"kind": "human", "uid": "not-a-uid", "handle": "mumuian-x",
         "display_name": "不合格"},
        token=admin_token,
    )
    assert status == 400, body
    assert "uid" in str(body).lower()
    assert _count(db, "SELECT COUNT(*) FROM accounts WHERE handle = ?",
                  ("mumuian-x",)) == 0


def test_human_registration_requires_the_kernel_uid(client, admin_token):
    """没带 uid ⇒ 400：牧笛不在人类账号上自铸号（否则同名不同人）。"""
    status, body = client.post(
        "/accounts", {"kind": "human", "handle": "mumuian-y", "display_name": "无号"},
        token=admin_token)
    assert status == 400, body
    assert body.get("code") == "uid_required"


def test_human_registration_requires_operator_credentials(client, db):
    """建人要 admin token / 邀请码（与注册 agent 同一套门禁）。"""
    status, body = client.post(
        "/accounts", {"kind": "human", "uid": HUMAN_UID, "handle": HUMAN_HANDLE,
                      "display_name": HUMAN_DISPLAY})
    assert status == 403, body
    assert _count(db, "SELECT COUNT(*) FROM accounts WHERE uid = ?", (HUMAN_UID,)) == 0


def test_uid_of_an_agent_cannot_become_a_human(client, admin_token):
    """一个号只能有一种 kind：拿 agent 的 uid 建人 ⇒ 409。"""
    agent_uid = _agent_uid(client)
    status, body = client.post(
        "/accounts",
        {"kind": "human", "uid": agent_uid, "handle": "conflict-human",
         "display_name": "冲突"},
        token=admin_token,
    )
    assert status == 409, body
    assert body.get("code") == "uid_kind_conflict"


def test_unknown_kind_is_rejected(client, admin_token):
    status, body = client.post("/accounts", {"kind": "robot", "handle": "r-bot",
                                             "display_name": "机器人"},
                               token=admin_token)
    assert status == 400, body


# ══════════════════════════════════════════════════════════════════
#  ② device_key：一次性明文 / 只存哈希 / 有效期 / 吊销
# ══════════════════════════════════════════════════════════════════

def test_device_key_is_returned_once_and_only_the_hash_is_stored(client, admin_token, human, db):
    status, body = _issue_key(client, admin_token, label="网页")
    assert status == 201, body
    key = body["device_key"]
    assert key.startswith("flute_dk_")
    assert body["uid"] == HUMAN_UID and body["handle"] == HUMAN_HANDLE
    assert len(body["key_id"]) == 12
    assert body["expires_at"], "默认 30 天有效期必须落库并在响应里可见"
    assert body["label"] == "网页"

    row = db.execute(
        "SELECT * FROM credentials WHERE uid = ? AND cred_type = 'device_key'",
        (HUMAN_UID,)).fetchone()
    assert row is not None
    assert row["secret_hash"] == identity.hash_device_key(key)
    assert row["secret_hash"] != key, "库里只许有哈希"
    assert row["expires_at"] == body["expires_at"]
    # 清单接口不回明文
    status, listing = client.get(f"/accounts/{HUMAN_UID}/device-keys")
    assert status == 200, listing
    assert listing["device_keys"][0]["key_id"] == body["key_id"]
    assert key not in str(listing)


def test_device_key_authenticates_as_that_human(client, admin_token, human, db):
    """验收核心：用签发的 key 发消息，落库的 `sender_uid` 必须是这个 uid。"""
    _, issued = _issue_key(client, admin_token)
    key = issued["device_key"]
    agent_uid = _agent_uid(client)

    status, me = client.get("/me", token=key)
    assert status == 200, me
    assert me["uid"] == HUMAN_UID and me["kind"] == "human"

    status, sent = _send_as(client, key, agent_uid)
    assert status == 201, sent
    assert sent["sender_uid"] == HUMAN_UID
    assert sent["sender_uid"] not in ("admin", HUMAN_HANDLE)

    row = db.execute(
        "SELECT sender_uid FROM flute_messages WHERE msg_id = ?",
        (sent["msg_id"],)).fetchone()
    assert row is not None and row["sender_uid"] == HUMAN_UID


def test_a_wrong_device_key_is_401(client):
    status, body = _send_as(client, "flute_dk_" + "0" * 32, "someone")
    assert status == 401, body


def test_an_expired_device_key_is_401(client, admin_token, human, db):
    _, issued = _issue_key(client, admin_token)
    db.execute("UPDATE credentials SET expires_at = '2000-01-01 00:00:00'"
               " WHERE uid = ? AND cred_type = 'device_key'", (HUMAN_UID,))
    db.commit()
    status, body = _send_as(client, issued["device_key"], "someone")
    assert status == 401, body
    status, listing = client.get(f"/accounts/{HUMAN_UID}/device-keys")
    assert status == 200 and listing["device_keys"][0]["active"] is False


def test_a_revoked_device_key_stops_working(client, admin_token, human, db):
    _, issued = _issue_key(client, admin_token)
    key = issued["device_key"]
    agent_uid = _agent_uid(client)
    assert _send_as(client, key, agent_uid)[0] == 201

    status, revoked = client.delete(f"/accounts/{HUMAN_UID}/device-keys/"
                                     f"{issued['key_id']}", token=admin_token)
    assert status == 200, revoked
    assert revoked["revoked"] == 1

    status, body = _send_as(client, key, agent_uid)
    assert status == 401, body
    # 行不删：审计面要能回答「这把 key 什么时候失效」
    row = db.execute(
        "SELECT revoked_at FROM credentials WHERE uid = ? AND cred_type = 'device_key'",
        (HUMAN_UID,)).fetchone()
    assert row is not None and row["revoked_at"]
    # 再吊销一次没有命中行（不是错误）
    status, again = client.delete(f"/accounts/{HUMAN_UID}/device-keys/"
                                    f"{issued['key_id']}", token=admin_token)
    assert status == 200 and again["revoked"] == 0


def test_revoking_without_key_id_drops_every_device_key(client, admin_token, human):
    _, first = _issue_key(client, admin_token, label="a")
    _, second = _issue_key(client, admin_token, label="b")
    status, revoked = client.delete(f"/accounts/{HUMAN_UID}/device-keys",
                                     token=admin_token)
    assert status == 200 and revoked["revoked"] == 2
    for issued in (first, second):
        assert _send_as(client, issued["device_key"], "someone")[0] == 401


def test_device_key_ttl_zero_means_never_expires(client, admin_token, human):
    status, body = _issue_key(client, admin_token, ttl_days=0)
    assert status == 201, body
    assert body["expires_at"] == ""


def test_device_keys_belong_to_humans_only(client, admin_token):
    """agent 走 agent_key：给它签 device_key 是 400（凭据体系不串）。"""
    agent_uid = _agent_uid(client)
    status, body = _issue_key(client, admin_token, uid=agent_uid)
    assert status == 400, body
    assert body.get("code") == "not_a_human_account"


# ══════════════════════════════════════════════════════════════════
#  ③ 目录：/agents 只列活 agent；/accounts 才有人
# ══════════════════════════════════════════════════════════════════

def test_agents_directory_lists_only_live_agents(client, human):
    status, rows = client.get("/agents")
    assert status == 200, rows
    for row in rows:
        assert {"uid", "handle", "display_name", "online"} <= set(row)
        assert row["kind"] == "agent"
        assert row["uid"] != HUMAN_UID
    assert all(r["agent_id"] != HUMAN_UID for r in rows)

    status, humans = client.get("/accounts?kind=human")
    assert status == 200, humans
    assert all(h["kind"] == "human" for h in humans)
    assert HUMAN_UID in [h["uid"] for h in humans]
    human_row = next(h for h in humans if h["uid"] == HUMAN_UID)
    assert human_row["online"] is False


def test_get_account_by_uid_and_handle(client, human):
    for value in (HUMAN_UID, HUMAN_HANDLE):
        status, body = client.get(f"/accounts/{value}")
        assert status == 200, body
        assert body["uid"] == HUMAN_UID and body["kind"] == "human"
