"""智能体 → 人 的下发腿：频道接口、事件账本、HTTP 拉取 ack
================================================================================

现场（2026-11-21 16:20–16:30，只读查生产库）暴露的三处断点，本文件逐条钉住：

1. **频道接口不回事件** —— 智能体的回包走的是
   `POST /api/v1/channels/dm:{uid}:{uid}/messages`；这条路径落库了、却**不进
   事件账本**，于是网页端 SSE 只看得到「人发的」，agent 的回复永不出现
   （刷新页面才看得到历史）。
2. **三段 dm 静默不投** —— `_notify_channel` 只认五段 `dm:{fw}:{id}:{fw}:{id}`
   的**智能体之间**键；人进目录后 1:1 键是 `dm:{uid}:{uid}`（三段），老解析器
   对它「什么也没发生」：既不投递、也不写 `no_connection` 告警
   ⇒ 消息在 `pending_deliveries` 里躺到 TTL 过期，无人察觉。
3. **HTTP 拉取不算 ack** —— 网页端不挂 WS（只有 SSE ＋ 轮询），
   `_ws_replay_pending_deliveries()` 永远等不到它；没有读侧 ack，
   `device_cursors` 永远空、`attempts` 恒 0、队列只增不减。

三条都是「智能体 → 人」这条腿的，反方向（人 → 智能体）本来通，
所以本文件同时保留一条反向断言，防止修好一条腿踩坏另一条。
"""

import json
import os
import sqlite3
import sys
import time
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

HUMAN_UID = "K8PMERMPYZXYYW9S"
HUMAN_HANDLE = "mumuian"


def _msg_id() -> str:
    return "HDM" + uuid.uuid4().hex.upper()[:22]


def _agent_uid(client, agent_id="test:a") -> str:
    status, rows = client.get("/agents")
    assert status == 200, rows
    for row in rows:
        if row.get("agent_id") == agent_id and row.get("uid"):
            return row["uid"]
    raise AssertionError(f"{agent_id} 缺 uid：{rows}")


@pytest.fixture
def human(client, admin_token, db):
    status, body = client.post(
        "/accounts",
        {"kind": "human", "uid": HUMAN_UID, "handle": HUMAN_HANDLE,
         "display_name": "牧羊人"},
        token=admin_token,
    )
    assert status == 201, body
    status, key = client.post(
        f"/accounts/{HUMAN_UID}/device-keys", {"label": "web"}, token=admin_token)
    assert status == 201, key
    yield {"uid": HUMAN_UID, "key": key["device_key"]}
    db.execute("DELETE FROM credentials WHERE uid = ?", (HUMAN_UID,))
    db.execute("DELETE FROM accounts WHERE uid = ?", (HUMAN_UID,))
    db.execute("DELETE FROM pending_deliveries")
    db.commit()


def _open_conversation(client, human, peer_handle):
    """人先发一句：把 1:1 会话建出来（seq=1），返回 conversation_id。"""
    status, body = client.post(
        "/messages",
        {"to": peer_handle, "msg_id": _msg_id(), "msg_type": "chat",
         "content": "在吗"},
        token=human["key"],
    )
    assert status == 201, body
    return body["conversation_id"]


def _agent_reply(client, agent_id, sender_label, human_uid, conversation_id, text):
    """智能体的回包 —— 走生产上真正走的那条：频道接口。"""
    chan = f"dm:{_agent_uid(client, agent_id)}:{human_uid}"
    status, body = client.post(
        f"/channels/{chan}/messages",
        {"sender": sender_label, "content": text, "type": "chat",
         "origin": f"flute:{agent_id}", "conversation_id": conversation_id},
    )
    assert status in (200, 201), body
    return body


def _pending_rows(db, uid):
    return db.execute(
        "SELECT * FROM pending_deliveries WHERE uid = ?", (uid,)).fetchall()


def _message(db, msg_id):
    return db.execute("SELECT * FROM flute_messages WHERE id = ?", (msg_id,)).fetchone()


# ══════════════════════════════════════════════════════════════════
#  ① 智能体 → 人：落库、入队、写 no_connection 告警、进事件账本
# ══════════════════════════════════════════════════════════════════

def test_agent_reply_to_human_is_queued_alerted_and_in_events(
        client, admin_token, human, db):
    cid = _open_conversation(client, human, "test:a")
    body = _agent_reply(client, "test:a", "test:a", human["uid"], cid, "羊在，收到")

    mid = body["id"]
    row = _message(db, mid)
    assert row is not None, body
    assert row["delivery_status"] == "pending", dict(row)
    assert row["unified_conv_id"] == cid
    assert row["sender_uid"] == _agent_uid(client, "test:a")

    # 落库即入队（账号级持久队列）
    pending = _pending_rows(db, human["uid"])
    assert [p["row_id"] for p in pending] == [mid]
    assert pending[0]["attempts"] == 0

    # 人没有 WS 设备 ⇒ 必须留痕（静默积压是本次故障的根因）
    alerts = db.execute(
        "SELECT * FROM flute_connection_alerts"
        " WHERE agent_id = ? AND event = 'no_connection'"
        " AND msg_id = ?", (human["uid"], mid)).fetchall()
    assert alerts, "人类目标无活连接时必须写 no_connection 告警"

    # 事件账本：网页端 SSE 靠它看到「agent 回了」
    status, events = client.get(
        f"/conversations/{cid}/events?after_id=0", token=human["key"])
    assert status == 200, events
    ids = [e["payload"].get("id") for e in events.get("events") or []]
    assert mid in ids, f"agent 回包没进事件账本：{ids}"


# ══════════════════════════════════════════════════════════════════
#  ② HTTP 拉取即 ack：队列出队、设备游标出现、状态离开 pending
# ══════════════════════════════════════════════════════════════════

def test_human_http_pull_acks_and_drains_the_queue(client, human, db):
    cid = _open_conversation(client, human, "test:a")
    body = _agent_reply(client, "test:a", "test:a", human["uid"], cid, "第二条")
    mid = body["id"]
    assert len(_pending_rows(db, human["uid"])) == 1

    status, page = client.get(
        f"/conversations/{cid}/messages?after_seq=0&limit=50", token=human["key"])
    assert status == 200, page
    assert any(m["id"] == mid for m in page["messages"]), page

    # 拉到了 = 收到了
    assert _pending_rows(db, human["uid"]) == [], "HTTP 拉取没有把队列清掉"
    assert _message(db, mid)["delivery_status"] == "delivered"
    cursors = db.execute(
        "SELECT * FROM device_cursors WHERE uid = ? AND conversation_id = ?",
        (human["uid"], cid)).fetchall()
    assert cursors, "设备游标没出现（网页端重连补发的锚）"
    assert cursors[0]["last_seq"] >= 2
    receipt = db.execute(
        "SELECT * FROM receipts WHERE uid = ? AND conversation_id = ?",
        (human["uid"], cid)).fetchone()
    assert receipt and receipt["delivered_seq"] >= 2


def test_pull_ack_does_not_drain_what_the_client_did_not_fetch(client, human, db):
    """只拉到前几页 ⇒ 只 ack 到手的那一截（宁多推一条，不提前说出队）。"""
    cid = _open_conversation(client, human, "test:a")
    _agent_reply(client, "test:a", "test:a", human["uid"], cid, "回一")
    last = _agent_reply(client, "test:a", "test:a", human["uid"], cid, "回二")
    assert len(_pending_rows(db, human["uid"])) == 2

    # 只拉到「回一」这一页（seq=2）：ack 到 2，「回二」(seq=3) 仍欠着
    status, page = client.get(
        f"/conversations/{cid}/messages?after_seq=1&limit=1", token=human["key"])
    assert status == 200, page
    assert [m["seq"] for m in page["messages"]] == [2], page

    left = _pending_rows(db, human["uid"])
    assert [p["row_id"] for p in left] == [last["id"]], left


# ══════════════════════════════════════════════════════════════════
#  ③ 老链路不回归：智能体 ↔ 智能体（五段 dm）照旧入队 + 告警
# ══════════════════════════════════════════════════════════════════

def test_agent_to_agent_dm_still_queues_and_alerts(client, admin_token, db):
    status, body = client.post(
        "/channels/dm:test:a:test:b/messages",
        {"sender": "test:a", "content": "A 给 B 的话", "type": "chat"},
    )
    assert status in (200, 201), body
    mid = body["id"]
    row = _message(db, mid)
    assert row["delivery_status"] == "pending", dict(row)
    assert _agent_uid(client, "test:b") in [p["uid"] for p in db.execute(
        "SELECT uid FROM pending_deliveries").fetchall()]
    # 五段 dm 的 no_connection 告警由**投递泵**（_ws_notify_agent）写，
    # 不在 POST 的返回路径上 ⇒ 必须等一小会儿，不能在返回后立刻断言。
    deadline = time.time() + 5
    alerts = []
    while time.time() < deadline and not alerts:
        alerts = db.execute(
            "SELECT * FROM flute_connection_alerts WHERE event = 'no_connection'"
            " AND msg_id = ?", (mid,)).fetchall()
        if not alerts:
            time.sleep(0.05)
    assert alerts, "五段 dm 的 no_connection 告警不能因为这次改动丢掉"


def test_orphan_pending_rows_are_pruned_on_schema_ensure(db):
    """消息行已经不在的待投行（孤儿）必须被清掉 —— 否则 attempts 恒 0 地永久泄漏。"""
    import sys

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if repo not in sys.path:
        sys.path.insert(0, repo)
    import unified_delivery

    orphan_row = db.execute(
        "INSERT INTO flute_messages (channel_id, sender, content, msg_type,"
        " created_at, delivery_status, sender_uid)"
        " VALUES ('dm:ghost:ghost', 'ghost', 'x', 'chat', datetime('now','localtime'),"
        " 'pending', 'ghost')").lastrowid
    db.execute(
        "INSERT INTO pending_deliveries (uid, msg_id, row_id, conversation_id, seq,"
        " enqueued_at, attempts) VALUES (?, ?, ?, '', NULL,"
        " datetime('now','localtime'), 0)",
        ("GHOSTUID", f"row:{orphan_row}", orphan_row))
    db.commit()

    # 消息行被删（正是生产上发生的：行没了、队列还欠着）
    db.execute("DELETE FROM flute_messages WHERE id = ?", (orphan_row,))
    db.commit()
    assert db.execute(
        "SELECT COUNT(*) FROM pending_deliveries WHERE uid = 'GHOSTUID'"
    ).fetchone()[0] == 1

    unified_delivery.ensure_delivery_schema(db)
    db.commit()
    assert db.execute(
        "SELECT COUNT(*) FROM pending_deliveries WHERE uid = 'GHOSTUID'"
    ).fetchone()[0] == 0, "孤儿待投行没被清掉"



def test_human_to_agent_still_delivers(client, human, db):
    """反方向（本来通的那条腿）不能被改坏：消息仍按 agent_id 入队。"""
    cid = _open_conversation(client, human, "test:a")
    row = db.execute(
        "SELECT * FROM flute_messages WHERE unified_conv_id = ? ORDER BY id DESC LIMIT 1",
        (cid,)).fetchone()
    assert row["delivery_status"] in ("pending", "delivered"), dict(row)
    pending = [p["uid"] for p in db.execute("SELECT uid FROM pending_deliveries")]
    assert _agent_uid(client, "test:a") in pending
