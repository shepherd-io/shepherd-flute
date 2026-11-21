"""归属校验 · Ownership Gate（设计 §L1「Story 授权模型」）—— 验收用例

设计依据：设计文档 §L1 Story 授权模型（用户已审定）。

第一性结论（设计 §五）：
  · **通信能力 ≠ 调度权限** —— 能回话 ≠ 能派任务
  · **回应不构成授权** —— `deliver` / `answer` 不产生新任务

落地成一条入口规则：**点对点消息只能送给「本条会话的对端」（即派发者）**。
两个视角看的是同一条规则：
  · 发送方视角：**只能回给派发者** —— 不得向第三方发起
  · 收信方视角：**不属于我在办的那一条任务** —— 不属于就收不到

拒绝发生在**投递之前**（不落库、不进延迟队列）⇒ 接收方根本收不到 ⇒
**不处理、不回话** —— 这是结构性的，不依赖接收方的自觉。

本文件对应用户验收标准 1–5（逐条见各用例 docstring）。所有用例都跑在
隔离实例上（`conftest.flute`：临时 `FLUTE_DATA_DIR` + 随机端口 +
`FLUTE_DELAY_SECONDS=0` + `FLUTE_ECHO_WINDOW=0`，v5.2 起延迟与回声窗口解耦），走真实 REST，不 import 内部函数。
"""

import os
import subprocess
import sys
import time

import pytest

from conftest import (
    ADMIN_TOKEN_FILE,
    AGENT_A,
    AGENT_B,
    AGENT_C,
    NAME_A,
    NAME_B,
    NAME_C,
    REPO_ROOT,
    SERVER_PY,
    FluteClient,
    _free_port,
    conv_row,
)

AUDIT_URL = "/ownership/audit"


# ── 工具 ────────────────────────────────────────────────────────

def open_task(client, sender=AGENT_A, to_name=NAME_B, content="派活：起一条主线",
              story_id="story-ownership-1"):
    """开启一条协作会话，返回 (conversation_id, message_id)。"""
    status, data = client.send(sender, to_name, content, "task", story_id=story_id)
    assert status == 201, data
    return data["conversation_id"], data["message_id"]


def audit_items(client, query=""):
    status, payload = client.get(f"{AUDIT_URL}{query}")
    assert status == 200, payload
    return payload


def count(db, table):
    return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# ═══════════════════════════════════════════════════════════════
#  验收 1 · 归属校验：三类消息各自的处理结果
#    ① 属于我在办的任务   ⇒ 处理
#    ② 不属于我在办的任务 ⇒ 拒绝 + 留痕
#    ③ 无归属信息         ⇒ 拒绝 + 留痕
# ═══════════════════════════════════════════════════════════════

def test_class1_belongs_to_my_open_task_is_accepted(client, db):
    """① 属于我在办的任务 ⇒ **处理**（且只回给派发者）。

    A 派 task 给 B（会话 conv）⇒ B 在办的就是这一条。
    B 带 conv 回 feedback ⇒ 属于 B 在办的任务 ⇒ 放行、落库、投递。
    """
    conv, task_msg_id = open_task(client)
    before_msgs = count(db, "flute_messages")

    status, data = client.send(
        AGENT_B, NAME_A, "收到，有一处疑问", "feedback",
        conversation_id=conv, parent_task_id=task_msg_id,
    )
    assert status == 201, data

    row = db.execute(
        "SELECT * FROM flute_messages WHERE id = ?", (data["message_id"],)
    ).fetchone()
    assert row["conversation_id"] == conv
    assert row["sender"] == AGENT_B
    assert row["msg_type"] == "feedback"
    assert count(db, "flute_messages") == before_msgs + 1
    # 正常归属 ⇒ 零审计
    assert count(db, "flute_ownership_audit") == 0


def test_class2_not_my_task_is_rejected_and_audited(client, db):
    """② 不属于我在办的任务 ⇒ **拒绝 + 留痕**（不处理、不回话）。

    A 派 task 给 B（会话 conv，对端 = B）。A 却把 feedback 写给**第三方 C**：
    对 C 来说，这条消息不属于它在办的任务 ⇒ 投递前就被拦下。
    """
    conv, _ = open_task(client)
    before_msgs = count(db, "flute_messages")

    status, data = client.send(
        AGENT_A, NAME_C, "这条消息想拉个外人进来", "feedback", conversation_id=conv,
    )
    assert status == 409, data
    assert data["error"] == "ownership_rejected"
    assert data["code"] == "not_my_task"
    assert conv in data["reason"] and NAME_C in data["reason"]  # 原因可读、含归属

    # 未处理：目标 C 根本没收到（不落库 ⇒ 不可能回话）
    assert count(db, "flute_messages") == before_msgs
    # 留痕
    payload = audit_items(client)
    assert payload["count"] == 1
    item = payload["items"][0]
    assert item["reason_code"] == "not_my_task"
    assert item["sender"] == AGENT_A
    assert item["recipient"] == AGENT_C
    assert item["conversation_id"] == conv
    assert item["mode"] == "enforce"
    assert item["reason"] and item["created_at"]


def test_class2b_third_party_cannot_speak_into_a_conversation_it_is_not_part_of(client, db):
    """② 变体：第三方不能往「别人的会话」里插话（不是参与方）。"""
    conv, _ = open_task(client)
    status, data = client.send(
        AGENT_C, NAME_B, "我来插一句", "feedback", conversation_id=conv,
    )
    assert status == 409, data
    assert data["code"] == "sender_not_participant"
    assert audit_items(client)["items"][0]["reason_code"] == "sender_not_participant"


def test_class3_message_without_ownership_is_rejected_and_audited(client, db):
    """③ 无归属信息 ⇒ **拒绝 + 留痕**（且绝不自动长出会话）。

    `feedback` 既不是开启类型、又没有 `conversation_id` —— 没有任何线索
    说明它属于哪一条任务。
    """
    status, data = client.send(AGENT_A, NAME_B, "无归属的回复", "feedback")
    assert status == 409, data
    assert data["error"] == "ownership_rejected"
    assert data["code"] == "missing_ownership"

    payload = audit_items(client)
    assert payload["count"] == 1
    assert payload["items"][0]["reason_code"] == "missing_ownership"
    assert payload["items"][0]["conversation_id"] == ""


def test_class3b_message_citing_an_unknown_conversation_is_rejected(client, db):
    """③ 变体：引用了不存在的会话 ⇒ 同样拒绝（归属不可确认）。"""
    status, data = client.send(
        AGENT_A, NAME_B, "引用一个不存在的会话", "feedback",
        conversation_id="conv-not-a-real-one",
    )
    assert status == 409, data
    assert data["code"] == "unknown_conversation"
    assert audit_items(client)["items"][0]["reason_code"] == "unknown_conversation"


# ═══════════════════════════════════════════════════════════════
#  验收 2 · 只回派发者（不得向第三方发起）
# ═══════════════════════════════════════════════════════════════

def test_reply_may_only_go_to_the_dispatcher(client, db):
    """同一条会话里：回派发者 ✅ / 回第三方 ❌ —— 对照组，证明拦的是「对象」而非「内容」。"""
    conv, task_msg_id = open_task(client)

    # 回派发者（A）→ 放行
    status, ok = client.send(
        AGENT_B, NAME_A, "回给派发者：已看到", "feedback",
        conversation_id=conv, parent_task_id=task_msg_id,
    )
    assert status == 201, ok

    # 同一发送方、同一会话、同一类型，只把**收件人**换成第三方 → 拒绝
    status, bad = client.send(
        AGENT_B, NAME_C, "回给第三方：同样的话", "feedback",
        conversation_id=conv, parent_task_id=task_msg_id,
    )
    assert status == 409, bad
    assert bad["code"] == "not_my_task"

    # 第三方的信箱里没有任何东西（未落库、未投递）
    leak = db.execute(
        "SELECT COUNT(*) FROM flute_messages WHERE to_name = ?", (NAME_C,)
    ).fetchone()[0]
    assert leak == 0


def test_dispatcher_field_must_match_the_conversation_initiator(client, db):
    """`dispatcher` 冒名：显式声明的派发者必须与会话发起者一致。"""
    conv, _ = open_task(client)
    status, data = client.send(
        AGENT_B, NAME_A, "冒名派发", "feedback",
        conversation_id=conv, dispatcher=AGENT_C,
    )
    assert status == 409, data
    assert data["code"] == "dispatcher_mismatch"
    assert audit_items(client)["items"][0]["reason_code"] == "dispatcher_mismatch"


# ═══════════════════════════════════════════════════════════════
#  验收 2 续 · 归属链（parent_task_id）
# ═══════════════════════════════════════════════════════════════

def test_parent_task_id_must_be_a_task_dispatched_to_me(client, db):
    """只能推进「派发给你的那一条」：挂到别人的任务上 ⇒ 拒绝。"""
    conv_ab, msg_ab = open_task(client, AGENT_A, NAME_B, "派给 B 的活")
    _, msg_ac = open_task(client, AGENT_A, NAME_C, "派给 C 的活")

    # B 把回复挂在「派给 C 的那条」上 → 归属链断开
    status, bad = client.send(
        AGENT_B, NAME_A, "挂错归属链", "feedback",
        conversation_id=conv_ab, parent_task_id=msg_ac,
    )
    assert status == 409, bad
    assert bad["code"] == "parent_not_mine"

    # 挂到自己那条上 → 放行（同一发送方、同一会话，只换 parent）
    status, ok = client.send(
        AGENT_B, NAME_A, "挂对归属链", "feedback",
        conversation_id=conv_ab, parent_task_id=msg_ab,
    )
    assert status == 201, ok

    # 不存在的 parent → 同样拒绝
    status, bad2 = client.send(
        AGENT_B, NAME_A, "挂到不存在的消息上", "feedback",
        conversation_id=conv_ab, parent_task_id="99999999",
    )
    assert status == 409, bad2
    assert bad2["code"] == "parent_not_mine"


# ═══════════════════════════════════════════════════════════════
#  验收 3 · 不自动长任务（收到消息 ⇒ 无新 Story / 无新会话）
# ═══════════════════════════════════════════════════════════════

def test_rejection_never_grows_a_new_conversation(client, db):
    """被拒绝的消息**不产生新会话、不产生新消息** —— 源头不长任务。"""
    # ① 无归属信息
    status, _ = client.send(AGENT_A, NAME_B, "无归属", "feedback")
    assert status == 409
    assert count(db, "flute_conversations") == 0
    assert count(db, "flute_messages") == 0

    # ② 不属于对方（先有一条合法会话）
    conv, _ = open_task(client)
    convs_before = count(db, "flute_conversations")
    msgs_before = count(db, "flute_messages")

    status, _ = client.send(
        AGENT_A, NAME_C, "不属于 C 的任务", "feedback", conversation_id=conv)
    assert status == 409
    assert count(db, "flute_conversations") == convs_before
    assert count(db, "flute_messages") == msgs_before

    # 冒名派发 / 错挂归属链 —— 同样不落库
    status, _ = client.send(
        AGENT_B, NAME_A, "冒名", "feedback", conversation_id=conv, dispatcher=AGENT_C)
    assert status == 409
    status, _ = client.send(
        AGENT_B, NAME_A, "错挂", "feedback", conversation_id=conv, parent_task_id="424242")
    assert status == 409
    assert count(db, "flute_conversations") == convs_before
    assert count(db, "flute_messages") == msgs_before

    # 四条拒绝都留了痕（无归属 / 不属于对方 / 冒名派发 / 错挂归属链）
    assert audit_items(client)["count"] == 4


# ═══════════════════════════════════════════════════════════════
#  验收 4 · 审计：拒绝记录可查（含原因）
# ═══════════════════════════════════════════════════════════════

def test_audit_endpoint_exposes_rejections_with_reasons(client, db):
    status, _ = client.send(AGENT_A, NAME_B, "无归属", "feedback")
    assert status == 409
    conv, _ = open_task(client)
    status, _ = client.send(AGENT_A, NAME_C, "不属于 C", "feedback", conversation_id=conv)
    assert status == 409

    payload = audit_items(client)
    assert payload["mode"] == "enforce"
    assert payload["count"] == 2
    codes = [i["reason_code"] for i in payload["items"]]
    assert codes == ["not_my_task", "missing_ownership"]  # 新的在前
    for item in payload["items"]:
        assert item["reason"], "审计必须带原因"
        assert item["mode"] and item["created_at"]
        assert len(item["content_digest"]) >= 10  # 只存摘要，不存正文
        assert "无归属" not in str(item)          # 正文不得进审计面

    # 按原因码过滤
    filtered = audit_items(client, "?code=missing_ownership")
    assert filtered["count"] == 1
    assert filtered["items"][0]["reason_code"] == "missing_ownership"

    # 非法原因码 → 400（不静默）
    status, bad = client.get(f"{AUDIT_URL}?code=nope")
    assert status == 400

    # limit 生效
    assert audit_items(client, "?limit=1")["count"] == 1


# ═══════════════════════════════════════════════════════════════
#  验收 5 · 不回归：正常归属的消息处理逐字不变
# ═══════════════════════════════════════════════════════════════

def test_normal_conversation_flow_is_unchanged(client, db):
    """task → feedback → reply → deliver 全链路照旧；状态机语义不变。"""
    conv, msg_id = open_task(client, story_id="story-unchanged")
    assert conv_row(db, conv)["last_type"] == "task"

    status, fb = client.send(
        AGENT_B, NAME_A, "有疑问", "feedback",
        conversation_id=conv, parent_task_id=msg_id, story_id="story-unchanged")
    assert status == 201, fb
    assert conv_row(db, conv)["last_type"] == "feedback"
    assert conv_row(db, conv)["feedback_count"] == 1

    status, rp = client.send(
        AGENT_A, NAME_B, "回答", "reply", conversation_id=conv,
        story_id="story-unchanged")
    assert status == 201, rp
    assert conv_row(db, conv)["last_type"] == "reply"

    status, dl = client.send(
        AGENT_B, NAME_A, "交付结果", "deliver", conversation_id=conv,
        story_id="story-unchanged")
    assert status == 201, dl
    assert conv_row(db, conv)["last_type"] == "deliver"

    # 正常链路零审计、零拒绝
    assert count(db, "flute_ownership_audit") == 0

    # 交付后对话关闭 —— 状态机语义不在本次范围内改变
    status, closed = client.send(
        AGENT_A, NAME_B, "交付后还想回", "feedback", conversation_id=conv)
    assert status == 409
    assert closed["error"] == "conversation_limit"


def test_chat_bypasses_the_ownership_gate(client, db):
    """`chat`（真源 bypass 类型）不参与协作 ⇒ 从未有归属可言，逐字不变地放行。"""
    status, data = client.send(AGENT_A, NAME_B, "FYI，不用回", "chat")
    assert status == 201, data
    assert count(db, "flute_ownership_audit") == 0


def test_unknown_type_is_still_reported_as_a_type_error(client, db):
    """错误归类不串门：未知类型仍按「类型不对」报，不被归属校验顶替。"""
    status, data = client.send(AGENT_A, NAME_B, "未知类型", "foobar")
    assert status == 409
    assert data["error"] == "conversation_limit"
    assert count(db, "flute_ownership_audit") == 0


# ═══════════════════════════════════════════════════════════════
#  可开关 / 可摘除（约束：新增层必须可单独关闭）
# ═══════════════════════════════════════════════════════════════

@pytest.fixture
def gate_env_server(tmp_path, admin_token):
    """按需启动「自定义 FLUTE_OWNERSHIP_GATE」的隔离实例。

    主 `flute` fixture 的环境是固定的，开关用例必须另起一个进程 ——
    否则测的就不是**部署面**的开关，只是内存里的一次赋值。
    """
    procs = []

    def _start(mode: str):
        data_dir = tmp_path / f"data-{mode}"
        data_dir.mkdir(parents=True, exist_ok=True)
        http_port, ws_port = _free_port(), _free_port()
        env = dict(os.environ)
        env["FLUTE_DATA_DIR"] = str(data_dir)
        env["FLUTE_DELAY_SECONDS"] = "0"
        env["FLUTE_ECHO_WINDOW"] = "0"
        env["FLUTE_OWNERSHIP_GATE"] = mode
        env.pop("PYTHONPATH", None)
        proc = subprocess.Popen(
            [sys.executable, SERVER_PY, "--host", "127.0.0.1",
             "--port", str(http_port), "--ws-port", str(ws_port)],
            cwd=REPO_ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        procs.append(proc)
        client = FluteClient(f"http://127.0.0.1:{http_port}")
        deadline = time.time() + 20
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"gate instance exited early ({proc.returncode}): "
                    f"{proc.stdout.read() if proc.stdout else ''}")
            try:
                if client.get("/agents")[0] == 200:
                    break
            except Exception:
                time.sleep(0.2)
        else:
            raise RuntimeError(f"gate instance ({mode}) not ready in 20s")
        with open(ADMIN_TOKEN_FILE) as f:
            token = f.read().strip()
        for agent_id, name in ((AGENT_A, NAME_A), (AGENT_B, NAME_B), (AGENT_C, NAME_C)):
            client.register(agent_id, name, "test", token)
        import sqlite3
        conn = sqlite3.connect(str(data_dir / "flute.db"))
        conn.row_factory = sqlite3.Row
        return client, conn, proc

    yield _start

    for proc in procs:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _unowned(client):
    """造一条「无归属信息」的消息，返回响应。"""
    return client.send(AGENT_A, NAME_B, "无归属的回复", "feedback")


def _to_a_third_party(client):
    """造一条「不属于收信方在办任务」的消息（验收 ① 第 ② 类）。

    这是**最能体现本层价值的探针**：改动前这条消息会被照投给第三方
    （CC 不在办的任务被唤醒）；本层把它挡在投递之前。开关用例必须用它，
    因为 `missing_ownership` 那条在改动前后都是 409（只是理由变清楚了）
    —— 拿它测开关，测不出开关到底关掉了什么。
    """
    conv, _ = open_task(client)
    return client.send(AGENT_A, NAME_C, "这条消息想拉个外人进来", "feedback",
                       conversation_id=conv)


@pytest.mark.parametrize("mode,expected_status,expected_audit", [
    ("enforce", 409, 1),   # 默认：拦下 + 留痕
    ("observe", 201, 1),   # 灰度：只记账不拦
    ("off", 201, 0),       # 摘除：既不拦也不记账
])
def test_gate_switch_changes_only_this_layer(gate_env_server, mode, expected_status,
                                             expected_audit):
    """同一探针在三种开关下的行为对照 —— 证明这层**可开关 / 可摘除**。

    探针 = 「A 把会话里的消息发给第三方 C」。改动前它会被投递；本层默认拦下。
    """
    client, db, _ = gate_env_server(mode)

    status, data = _to_a_third_party(client)
    assert status == expected_status, data

    delivered = db.execute("SELECT COUNT(*) FROM flute_messages").fetchone()[0]
    if mode == "enforce":
        assert delivered == 1, "被拦下的消息不得落库（=不得投递）"
    else:
        assert delivered == 2, "开关关闭/灰度时，消息照旧投递（回落既有行为）"

    audits = db.execute("SELECT COUNT(*) FROM flute_ownership_audit").fetchone()[0]
    assert audits == expected_audit
    status, payload = client.get(AUDIT_URL)
    assert payload["mode"] == mode
    assert payload["count"] == expected_audit
    if expected_audit:
        assert payload["items"][0]["reason_code"] == "not_my_task"
        assert payload["items"][0]["mode"] == mode


def test_observe_mode_still_audits_unowned_messages(gate_env_server):
    """`observe` 下「无归属信息」也留痕（否则灰度期看不到这类噪声）。"""
    client, db, _ = gate_env_server("observe")

    status, data = _unowned(client)
    # 观察模式不拦，随后由状态机兜底（既有行为）
    assert status == 409, data
    status, payload = client.get(AUDIT_URL)
    assert payload["mode"] == "observe"
    assert payload["count"] == 1
    assert payload["items"][0]["reason_code"] == "missing_ownership"
    assert payload["items"][0]["mode"] == "observe"
