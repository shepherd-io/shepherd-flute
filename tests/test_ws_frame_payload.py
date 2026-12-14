"""WS 帧 / HTTP payload 的一致性 + replay 不回头放自己的消息（#11）

三件被 #11 钉死的事，全部走**真实 HTTP + 真实 WS**（conftest 的隔离实例）：

  1. **replay 只补对端**：按游标补发不再把「我自己发的」回放给我自己；
     peer 的消息照旧补、设备游标照旧推进、持久队列照旧清账；
     我自己发的消息仍能从 HTTP 历史读到（不回放 ≠ 不可读）。
  2. **形状唯一来源**：replay 帧与实时帧都以 `unified_messages.message_payload()`
     为形状来源，只多 `replayed`（仅补发）与**文档化的废弃别名**
     （`WS_FRAME_DEPRECATED_ALIASES` / `WS_FRAME_DEPRECATED_EXTRAS`）。
  3. **`conversation_id` 是统一会话号**：两个面都是 `cv_…`；legacy `conv-…`
     只在明确命名的 `legacy_conversation_id` 里出现。

跑法：``python3 -m pytest tests/test_ws_frame_payload.py -q``
"""

import itertools
import pathlib
import sqlite3
import time
import uuid

import pytest

from conftest import REPO_ROOT, FluteClient  # noqa: F401  (fixtures 由 conftest 提供)

import flute_ws as ws
import unified_messages as um

pytest.importorskip("websockets")

_seq = itertools.count(1)
_fresh = itertools.count(1)


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _msg_id() -> str:
    return "WF" + uuid.uuid4().hex.upper()[:22]


def _wait(cond, timeout=6.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _agent(client, admin_token, tag: str) -> dict:
    """admin 注册一个 agent（拿 uid + agent_key，走真实口径）。"""
    handle = f"{tag}-{next(_fresh)}"
    status, body = client.post(
        "/agents", {"handle": handle, "display_name": f"帧形状{handle}",
                    "framework": "test"},
        token=admin_token)
    assert status == 201, (status, body)
    return {"uid": body["uid"], "handle": handle, "key": body["agent_key"]}


def _send(client, sender: dict, to_uid: str, content: str, *, msg_type="chat") -> dict:
    status, data = client.post(
        "/messages", {"to": to_uid, "content": content, "msg_id": _msg_id(),
                      "msg_type": msg_type}, token=sender["key"])
    assert status == 201, (status, data)
    return data


def _row_for(db, row_id):
    return db.execute("SELECT * FROM flute_messages WHERE id = ?", (int(row_id),)).fetchone()


def _payload_for(db, row, uid: str) -> dict:
    return um.message_payload(db, row, uid=uid)


#: 帧在 `message_payload()` 之上**允许**多出来的键：`replayed`（仅补发）
#: + 文档化的废弃别名（旧客户端读法，见 docs/ws-message-frames.md §3）
_ALLOWED_EXTRA = ({"replayed"}
                  | set(um.WS_FRAME_DEPRECATED_ALIASES)
                  | set(um.WS_FRAME_DEPRECATED_EXTRAS))


def _assert_frame_is_payload(frame: dict, payload: dict, *, replayed: bool):
    missing = set(payload) - set(frame)
    assert not missing, f"帧缺 message_payload() 的键：{sorted(missing)}"
    extra = set(frame) - set(payload)
    assert extra <= _ALLOWED_EXTRA, f"帧多出未文档化的键：{sorted(extra - _ALLOWED_EXTRA)}"
    if replayed:
        assert frame.get("replayed") is True, frame
    else:
        assert "replayed" not in frame, f"实时帧不该带 replayed：{frame}"
    # 身份权威字段 + 统一会话号（两个面同一口径）
    assert frame["sender_uid"] == payload["sender_uid"]
    assert frame["conversation_id"] == payload["conversation_id"]
    assert str(frame["conversation_id"]).startswith("cv_"), frame["conversation_id"]


# ══════════════════════════════════════════════════════════════════
#  1. replay 不回头放自己（#11 的核心）
# ══════════════════════════════════════════════════════════════════

def test_replay_excludes_my_own_messages(client, db, admin_token, ws_url):
    """双方向消息 + 落后游标 ⇒ 补发里 **0 条** 是我自己发的，peer 的照补。"""
    me = _agent(client, admin_token, "wf-me")
    peer = _agent(client, admin_token, "wf-peer")

    # ① 我先发 2 条（会话建立，seq 1/2 都是我自己的）
    mine = [_send(client, me, peer["uid"], _content("我发的")) for _ in range(2)]
    conv_id = mine[0]["conversation_id"]
    assert all(m["conversation_id"] == conv_id for m in mine)
    my_seqs = [m["seq"] for m in mine]
    assert my_seqs == [1, 2], my_seqs

    # ② 对端在我离线期间回 2 条（seq 3/4，落持久队列等重连）
    theirs = [_send(client, peer, me["uid"], _content("对端的")) for _ in range(2)]
    assert [m["seq"] for m in theirs] == [3, 4]
    assert _wait(lambda: db.execute(
        "SELECT COUNT(*) AS n FROM pending_deliveries WHERE uid = ?",
        (me["uid"],)).fetchone()["n"] == 2), "对端消息应先进持久队列"

    # ③ 重连 + 游标落后到 0 ⇒ 服务端「从 seq=1 起」补齐
    dev = ws.WsLiveClient(ws_url, me["key"], device_id="wf-box")
    try:
        dev.connect()
        assert dev.next_frame(timeout=8).get("event") == "connected"
        dev.drain()
        dev.send_json({"type": "sync", "cursors": {conv_id: 0}})
        frames = [f for f in dev.collect(timeout=6)
                  if isinstance(f, dict) and f.get("seq") is not None]
        assert frames, "补发一帧都没有（对端的消息丢了）"

        # ① 我自己的消息一条都不能回放给我
        own = [f for f in frames if f.get("sender_uid") == me["uid"]]
        assert own == [], f"补发把我的消息回放给我了：{[(f.get('id'), f.get('seq')) for f in own]}"
        assert not [f for f in frames if f.get("id") in {m["message_id"] for m in mine}]
        # ② 对端的消息一条不少、一条不多
        got = sorted(f["seq"] for f in frames)
        assert got == [3, 4], f"对端消息应恰好补齐一次：{got}"
        assert {f["id"] for f in frames} == {m["message_id"] for m in theirs}

        # ③ 设备游标推进到对端最后一条（自家消息不挡路）
        assert _wait(lambda: db.execute(
            "SELECT COUNT(*) AS n FROM device_cursors WHERE uid = ? AND device_id = ?"
            " AND conversation_id = ? AND last_seq >= 4",
            (me["uid"], "wf-box", conv_id)).fetchone()["n"] == 1), \
            "设备游标应按对端消息推进"
        # ④ 持久队列清账（补发 + 出队一次写全）
        assert _wait(lambda: db.execute(
            "SELECT COUNT(*) AS n FROM pending_deliveries WHERE uid = ?",
            (me["uid"],)).fetchone()["n"] == 0), "补发成功后持久队列应清空"
    finally:
        dev.shutdown()

    # ⑤ 不回放 ≠ 不可读：我自己的消息仍能从 HTTP 历史读到
    status, body = client.get(f"/conversations/{conv_id}/messages?after_seq=1",
                             token=me["key"])
    assert status == 200, (status, body)
    seen = {(m["conversation_id"], m["seq"], m["sender_uid"]) for m in body["messages"]}
    assert (conv_id, 2, me["uid"]) in seen, f"HTTP 历史应保留我自己的消息：{seen}"


# ══════════════════════════════════════════════════════════════════
#  2. 补发帧 = message_payload()（+ replayed）
# ══════════════════════════════════════════════════════════════════

def test_replay_frame_matches_message_payload(client, db, admin_token, ws_url):
    me = _agent(client, admin_token, "wf-shape-me")
    peer = _agent(client, admin_token, "wf-shape-peer")

    sent = _send(client, peer, me["uid"], _content("形状"))
    conv_id = sent["conversation_id"]

    dev = ws.WsLiveClient(ws_url, me["key"], device_id="wf-shape-box")
    try:
        dev.connect()
        assert dev.next_frame(timeout=8).get("event") == "connected"
        dev.send_json({"type": "sync", "cursors": {conv_id: 0}})
        frames = [f for f in dev.collect(timeout=6)
                  if isinstance(f, dict) and f.get("id") == sent["message_id"]]
        assert len(frames) == 1, f"应恰好补发一帧：{frames}"
        frame = frames[0]
    finally:
        dev.shutdown()

    row = _row_for(db, sent["message_id"])
    assert row is not None
    payload = _payload_for(db, row, me["uid"])
    _assert_frame_is_payload(frame, payload, replayed=True)

    # 统一会话号：帧里的 conversation_id 是 cv_…；legacy conv-… 另立字段
    assert frame["conversation_id"] == conv_id
    assert frame.get("unified_conv_id") == conv_id, "旧名字应与 conversation_id 同值"
    if row["conversation_id"]:
        assert frame.get("legacy_conversation_id") == row["conversation_id"]


# ══════════════════════════════════════════════════════════════════
#  3. 实时帧 = message_payload()（同一形状来源）
# ══════════════════════════════════════════════════════════════════

def test_live_frame_matches_message_payload(client, db, admin_token, ws_url):
    me = _agent(client, admin_token, "wf-live-me")
    peer = _agent(client, admin_token, "wf-live-peer")

    dev = ws.WsLiveClient(ws_url, me["key"], device_id="wf-live-box")
    try:
        dev.connect()
        assert dev.next_frame(timeout=8).get("event") == "connected"
        # 先关掉「先补发、再转实时」的闸（空游标 sync）—— 否则下面这条消息
        # 会走**补发**路径（带 replayed），测的就不是实时帧了。
        dev.send_json({"type": "sync", "cursors": {}})
        assert dev.next_frame(timeout=6, event="sync_complete") is not None
        dev.drain()
        sent = _send(client, peer, me["uid"], _content("实时"))
        frames = [f for f in dev.collect(timeout=6)
                  if isinstance(f, dict) and f.get("id") == sent["message_id"]]
        assert len(frames) == 1, f"实时帧应恰好一条：{frames}"
        frame = frames[0]
    finally:
        dev.shutdown()

    row = _row_for(db, sent["message_id"])
    payload = _payload_for(db, row, me["uid"])
    _assert_frame_is_payload(frame, payload, replayed=False)
    assert frame["conversation_id"] == sent["conversation_id"]
    # 旧客户端读的 `sender` / `type` 仍在（显式废弃别名），但身份看 sender_uid
    assert frame["sender"] == (row["sender"] or "")
    assert frame["type"] == frame["msg_type"]


# ══════════════════════════════════════════════════════════════════
#  4. 旧键 ACK（只带 `unified_conv_id`）仍要记账
# ══════════════════════════════════════════════════════════════════

def test_legacy_unified_conv_id_receipt_is_accepted(client, db, admin_token, ws_url):
    """旧客户端只发 `unified_conv_id`（不带 `conversation_id`）的回执。

    `unified_conv_id` 是 `conversation_id` 的**同值旧名字**（见
    `um.WS_FRAME_DEPRECATED_ALIASES`）。ACK 读取方若只认新名字，这类回执会被
    静默丢弃（`receipt_ack` 里带 `conversation_required`），设备/账号游标都不推进
    —— 投递记账停摆。这里钉住「旧键也认」。
    """
    me = _agent(client, admin_token, "wf-legacy-me")
    peer = _agent(client, admin_token, "wf-legacy-peer")

    dev = ws.WsLiveClient(ws_url, me["key"], device_id="wf-legacy-box")
    try:
        dev.connect()
        assert dev.next_frame(timeout=8).get("event") == "connected"
        # 关掉「先补发、再转实时」的闸，后面的帧才算实时帧
        dev.send_json({"type": "sync", "cursors": {}})
        assert dev.next_frame(timeout=6, event="sync_complete") is not None
        dev.drain()

        sent = _send(client, peer, me["uid"], _content("旧键回执"))
        conv_id = sent["conversation_id"]
        frames = [f for f in dev.collect(timeout=6) if f.get("id") == sent["message_id"]]
        assert len(frames) == 1, f"实时帧应恰好一条：{frames}"

        # 旧客户端回执：**只有** `unified_conv_id`，一个 `conversation_id` 都不带
        dev.send_json({"type": "receipt", "unified_conv_id": conv_id,
                       "seq": sent["seq"], "state": "read"})
        ack = dev.next_frame(timeout=6, event="receipt_ack")
        assert ack is not None, "旧键回执连 receipt_ack 都没有（静默忽略）"
        ack_data = ack.get("data") or {}
        assert not ack_data.get("error"), f"旧键回执被拒：{ack_data}"
        assert int(ack_data.get("read_seq") or 0) >= sent["seq"], ack
    finally:
        dev.shutdown()

    # 记账真的落地了：设备游标的已读位置按旧键推进
    row = db.execute(
        "SELECT last_read_seq FROM device_cursors"
        " WHERE device_id = ? AND conversation_id = ?",
        ("wf-legacy-box", conv_id)).fetchone()
    assert row is not None, "旧键回执没建出设备游标（记账没发生）"
    assert int(row["last_read_seq"] or 0) >= sent["seq"], dict(row)


def test_pump_readers_keep_legacy_conv_key_fallback():
    """队列侧去重/记账（`_already_sent` / `_mark_delivered`）也认旧键。

    这两处读的是**升级前就已排进设备队列的旧帧**——它们在服务端进程内存里，
    黑盒用例造不出来，所以这里做源码级契约：两个读取方都必须带
    `unified_conv_id` 回退，否则旧帧的去重与游标推进都会失效。
    """
    src = (pathlib.Path(REPO_ROOT) / "server.py").read_text(encoding="utf-8")
    for fn_name in ("_already_sent", "_mark_delivered"):
        start = src.index(f"def {fn_name}(")
        end = src.find("\n        def ", start + 1)
        body = src[start:end if end != -1 else len(src)]
        assert 'data.get("conversation_id")' in body, f"{fn_name} 没读新键"
        assert 'data.get("unified_conv_id")' in body, \
            f"{fn_name} 缺旧键 `unified_conv_id` 回退（旧帧会被误判/漏记账）"
