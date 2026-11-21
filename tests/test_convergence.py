"""会话收敛 · Session Convergence（设计 §L3）—— 验收用例

设计依据：设计文档 §L3「对话收敛 —— 落实『回应不构成授权』」（用户已审定）。

三条第一性结论（设计 §L3）：

  · **生命周期**：`发起 → 执行 → 交付 → 关闭`
  · **`deliver` / `answer` = 终态** ⇒ **对方不得再回**（含绕行类型 `chat`）
  · **幂等**：同 `msg_id` 不重复处理

⚠️ 设计里**明确不做**的：**「同一 conv 回合数上限」** —— 用户实测判定
「每轮都开新 conv ⇒ 每轮的计数器都被重置 ⇒ 永远达不到上限」，它在拦一个
根本不会累积的量。真正的拦截点在 源头（Story 所有者）/ 入口（归属校验）/
行为（汇总模式），不在本层的计数。（跨会话熔断另有归属，本层不做。）

本层落地的是**协议级的三道门**（全部是加法，各自可单独关掉）：

  ① 终态收敛  `FLUTE_TERMINAL_GATE` = enforce（默认）| observe | off
  ② 幂等      `FLUTE_IDEMPOTENCY`   = enforce（默认）| off
  ③ 类型对齐  `FLUTE_TYPE_ALIGN`    = enforce（默认）| observe | off

对应用户验收标准：

  1. 终态关闭：`deliver` 后再发 ⇒ 不被处理（不在库、不投递）
  2. 幂等：同 `msg_id` 重复投递 ⇒ 只处理一次
  3. 无改道重试：类型不符 ⇒ 直接失败报错（附合法类型清单），不静默改道
  4. 浪费下降：会话回执把状态摊开 ⇒ 发送方不必试探（审计面可数「被拒/去重」次数）
  5. 不回归：`query→answer` / `task→deliver` 等正常流程**逐字不变**

所有用例都跑在隔离实例上（`conftest.flute`：临时 `FLUTE_DATA_DIR` +
随机端口 + `FLUTE_DELAY_SECONDS=0` + `FLUTE_ECHO_WINDOW=0`（v5.2 起两者解耦：
延迟是两档投递窗口，回声窗口是内容层去重，必须分别归零）），走真实 REST，不 import 内部函数。
"""

import os
import sqlite3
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
    last_message,
)

AUDIT_URL = "/convergence/audit"

#: 真源类型集（含 deprecated 别名 done）—— 用于「逐类都不许穿过终态」的穷举用例
ALL_TYPES = ["chat", "task", "request", "feedback", "reply", "deliver", "query",
             "answer", "done"]


# ── 工具 ────────────────────────────────────────────────────────

def open_conv(client, sender=AGENT_A, to_name=NAME_B, content="派活：起一条主线",
              msg_type="task", **extra):
    """开启一条会话，返回 conversation_id。"""
    status, data = client.send(sender, to_name, content, msg_type, **extra)
    assert status == 201, data
    return data["conversation_id"]


def close_conv(client, conv, msg_type="deliver", sender=AGENT_B, to_name=NAME_A,
               content="交付完成"):
    """用终态类型关闭一条会话（回给派发者 ⇒ 归属校验放行）。"""
    status, data = client.send(sender, to_name, content, msg_type,
                               conversation_id=conv)
    assert status == 201, data
    return data


def count(db, table):
    return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def audit_items(client, query=""):
    status, payload = client.get(f"{AUDIT_URL}{query}")
    assert status == 200, payload
    return payload


# ═══════════════════════════════════════════════════════════════
#  ① 终态收敛 —— 验收 1「deliver 后再发 ⇒ 不被处理」
# ═══════════════════════════════════════════════════════════════

def test_feedback_after_deliver_is_refused_and_not_stored(client, db):
    """`deliver` 关闭会话后，同会话再发 `feedback` ⇒ 拒绝 + 不在库 + 留痕。"""
    conv = open_conv(client)
    close_conv(client, conv)
    before = count(db, "flute_messages")

    status, data = client.send(AGENT_A, NAME_B, "还有一个问题", "feedback",
                               conversation_id=conv)

    assert status == 409, data
    # 🔴 拒绝码纪律：**既有 `error` 逐字不变**，精确原因只走加法字段 `code`
    assert data["error"] == "conversation_limit"
    assert data["code"] == "terminal_conversation"
    assert "deliver" in data["reason"]
    # 「不被处理」的硬证据：不落库 ⇒ 不可能投递 ⇒ 接收方不可能再回
    assert count(db, "flute_messages") == before
    # 留痕
    items = audit_items(client, "?code=terminal_conversation")["items"]
    assert items and items[0]["conversation_id"] == conv
    assert items[0]["decision"] == "refused"


@pytest.mark.parametrize("msg_type", ALL_TYPES)
def test_no_type_can_cross_a_closed_conversation(client, db, msg_type):
    """🔴 关闭之后**任何**类型都不得再推进这条会话 —— 含绕行类型 `chat`。

    这是本次改造的关键一处：`chat` 绕过状态机（不建状态、不计数），
    所以改前它能**穿过**已关闭的会话（201）；终态收敛按「持久化的关闭痕」
    判定，绕行类型一样被拦。
    """
    conv = open_conv(client)
    close_conv(client, conv)
    before = count(db, "flute_messages")

    status, data = client.send(AGENT_A, NAME_B, f"关闭后再发 {msg_type}", msg_type,
                               conversation_id=conv)

    assert status == 409, f"{msg_type} 不该穿过已关闭的会话: {data}"
    assert data["error"] == "conversation_limit"
    assert data["code"] == "terminal_conversation"
    assert data["conversation"]["closed"] is True
    assert data["conversation"]["allowed_types"] == []
    assert count(db, "flute_messages") == before


def test_chat_after_answer_is_refused(client, db):
    """`answer` 同样是终态（一次性咨询回一次即关闭）。"""
    conv = open_conv(client, content="一次性咨询", msg_type="query")
    status, data = client.send(AGENT_B, NAME_A, "回答", "answer", conversation_id=conv)
    assert status == 201, data

    status, data = client.send(AGENT_A, NAME_B, "再补一句", "chat", conversation_id=conv)
    assert status == 409, data
    assert data["error"] == "conversation_limit"
    assert data["code"] == "terminal_conversation"
    assert "answer" in data["reason"]


def test_done_alias_also_closes_the_conversation(client, db):
    """`done` 是 `deliver` 的兼容别名 ⇒ 一样是终态（别名不改语义）。"""
    conv = open_conv(client)
    close_conv(client, conv, msg_type="done")

    assert conv_row(db, conv)["closed_type"] == "done"
    status, data = client.send(AGENT_A, NAME_B, "别名关闭后再发", "feedback",
                               conversation_id=conv)
    assert status == 409, data
    assert data["error"] == "conversation_limit"
    assert data["code"] == "terminal_conversation"


def test_closure_marks_are_persisted(client, db):
    """终态一旦成立就不再是普通状态：`closed_at` / `closed_type` 落库留痕。"""
    conv = open_conv(client)
    assert not (conv_row(db, conv)["closed_at"] or "")
    close_conv(client, conv)
    row = conv_row(db, conv)
    assert row["closed_type"] == "deliver"
    assert row["closed_at"]


def test_closure_does_not_affect_a_new_conversation(client, db):
    """关闭一条会话**不误伤新会话** —— 「要发起新任务 ⇒ 另起一条干净的会话」。"""
    conv = open_conv(client)
    close_conv(client, conv)
    before = count(db, "flute_conversations")

    new_conv = open_conv(client, sender=AGENT_B, to_name=NAME_A, content="新一轮协作")
    assert new_conv != conv
    assert count(db, "flute_conversations") == before + 1
    assert conv_row(db, new_conv)["closed_type"] == ""


def test_refusal_message_points_at_the_way_out(client):
    """拒绝文案是**写给发送方模型看的**：既有那句保留，再追加「已关闭 + 去哪儿」。

    加法纪律：既有拒绝那句话**逐字保留在前**（老客户端的解析不变），
    新信息以 `［…］` 追加在后 —— 既不改写又不丢可操作性。
    """
    conv = open_conv(client)
    close_conv(client, conv)
    status, data = client.send(AGENT_A, NAME_B, "关闭后再发", "feedback",
                               conversation_id=conv)
    assert status == 409
    assert "交付关闭" in data["reason"], "既有那句必须原样保留"
    assert "关闭" in data["reason"]
    assert "新会话" in data["reason"]


# ═══════════════════════════════════════════════════════════════
#  ② 幂等 —— 验收 2「同 msg_id 重复投递 ⇒ 只处理一次」
# ═══════════════════════════════════════════════════════════════

def test_same_msg_id_is_processed_once(client, db):
    """同 `msg_id` 重投 ⇒ 200 `duplicate`，返回**首投**的 message_id，不新增行。"""
    status, first = client.send(AGENT_A, NAME_B, "幂等首投", "task", msg_id="m-1")
    assert status == 201, first
    before = count(db, "flute_messages")

    status, second = client.send(AGENT_A, NAME_B, "幂等重投", "task", msg_id="m-1")

    assert status == 200, second
    assert second["duplicate"] is True
    assert second["message_id"] == first["message_id"]
    assert second["conversation_id"] == first["conversation_id"]
    assert count(db, "flute_messages") == before, "重复投递不得重复落库"
    # 只建了一条会话
    assert count(db, "flute_conversations") == 1


def test_duplicate_does_not_advance_conversation_state(client, db):
    """重复投递**不推进状态** —— 否则重放会把 feedback 上限白白烧掉。"""
    conv = open_conv(client, msg_id="open-1")
    status, _ = client.send(AGENT_B, NAME_A, "有一个疑问", "feedback",
                            conversation_id=conv, msg_id="fb-1")
    assert status == 201
    status, _ = client.send(AGENT_B, NAME_A, "有一个疑问（重投）", "feedback",
                            conversation_id=conv, msg_id="fb-1")
    assert status == 200

    row = conv_row(db, conv)
    assert row["feedback_count"] == 1, "同一 msg_id 的 feedback 只能算一次"
    assert row["round_count"] == 2, "round_count 也不该被重投推进"


def test_duplicate_is_audited_and_switchable(client, db):
    """重复投递留痕（`duplicate_message` / decision=deduplicated）。"""
    client.send(AGENT_A, NAME_B, "首投", "task", msg_id="m-2")
    client.send(AGENT_A, NAME_B, "重投", "task", msg_id="m-2")
    items = audit_items(client, "?code=duplicate_message")["items"]
    assert len(items) == 1
    assert items[0]["decision"] == "deduplicated"
    assert items[0]["sender"] == AGENT_A


def test_different_msg_id_is_a_new_message(client, db):
    """幂等键是**键**，不是内容：不同 msg_id 就是两条消息。"""
    client.send(AGENT_A, NAME_B, "同样内容", "task", msg_id="k-1")
    status, data = client.send(AGENT_A, NAME_B, "同样内容", "task", msg_id="k-2")
    assert status == 201, data
    assert data.get("duplicate") is None


def test_idempotency_is_scoped_per_sender(client, db):
    """同 `msg_id` 不同发送方 ⇒ 互不影响（键 = sender + msg_id）。"""
    client.send(AGENT_A, NAME_B, "A 的首投", "task", msg_id="shared")
    status, data = client.send(AGENT_B, NAME_A, "B 的首投", "task", msg_id="shared")
    assert status == 201, data
    assert data.get("duplicate") is None


def test_without_msg_id_behaviour_is_unchanged(client, db):
    """不给 `msg_id` ⇒ 一切照旧（不回归）：两条消息、两条会话。"""
    status1, first = client.send(AGENT_A, NAME_B, "无键消息", "task")
    status2, second = client.send(AGENT_A, NAME_B, "无键消息", "task")
    assert (status1, status2) == (201, 201)
    assert first["message_id"] != second["message_id"]
    assert count(db, "flute_messages") == 2


# ═══════════════════════════════════════════════════════════════
#  ③ 类型对齐 —— 验收 3「类型不符 ⇒ 直接失败报错，不改道」
# ═══════════════════════════════════════════════════════════════

def test_unknown_type_is_refused_with_the_legal_type_list(client, db):
    """未知类型 ⇒ 409（`error` 仍是既有的 `conversation_limit`）+ 精确 `code`
    + 正文里给出**合法类型清单**（发送方一次就能改对，不必改道试探）。"""
    before = count(db, "flute_messages")
    status, data = client.send(AGENT_A, NAME_B, "未知类型", "bogus_type")

    assert status == 409, data
    assert data["error"] == "conversation_limit"   # 既有拒绝码逐字不变
    assert data["code"] == "unknown_type"          # 精确原因走加法字段
    assert "bogus_type" in data["reason"]
    for t in ALL_TYPES:
        assert t in data["reason"], f"合法类型 {t} 应出现在拒绝正文里"
    assert data["allowed_types"] is not None
    assert count(db, "flute_messages") == before


def test_unknown_type_on_existing_conversation_is_refused(client, db):
    """已有会话里出现未知类型，也报**类型错误**（`code=unknown_type`）。

    这是消除「被拒再改道」浪费的关键：改前这类错误信息**指向另一个类型**
    （「收到任务后请用 feedback 或 deliver 回复」），发送方照着改道重发
    ⇒ 纯浪费一轮。改后同一句照样保留（逐字不变），但后面追加了精确诊断：
    「服务端不认识消息类型 bogus_type；合法类型：…」，发送方不必猜。
    """
    conv = open_conv(client)
    status, data = client.send(AGENT_A, NAME_B, "未知类型", "bogus_type",
                               conversation_id=conv)
    assert status == 409, data
    assert data["code"] == "unknown_type"
    assert "不认识" in data["reason"]
    assert "bogus_type" in data["reason"]


def test_unknown_type_is_not_silently_rerouted(client, db):
    """未知类型**不得**被静默改道成 `chat` 之类的合法类型后照投。"""
    client.send(AGENT_A, NAME_B, "未知类型不该被改道", "bogus_type")
    rows = db.execute(
        "SELECT COUNT(*) FROM flute_messages WHERE content = '未知类型不该被改道'"
    ).fetchone()[0]
    assert rows == 0


def test_all_legal_types_still_pass_type_alignment(client):
    """合法类型（含别名）一个都不许被类型对齐误伤 —— 开启类型照旧 201。"""
    for t in ("task", "request", "query"):
        status, data = client.send(AGENT_A, NAME_B, f"开启类型 {t}", t)
        assert status == 201, data
    status, data = client.send(AGENT_A, NAME_B, "闲聊不算协作", "chat")
    assert status == 201, data


def test_stored_type_is_never_rewritten(client, db):
    """线上 body 不改写：发 `done` 存 `done`，发 `deliver` 存 `deliver`。"""
    conv = open_conv(client)
    close_conv(client, conv, msg_type="done")
    assert db.execute(
        "SELECT msg_type FROM flute_messages WHERE conversation_id = ? AND id ="
        " (SELECT MAX(id) FROM flute_messages WHERE conversation_id = ?)",
        (conv, conv)).fetchone()["msg_type"] == "done"

    conv2 = open_conv(client)
    close_conv(client, conv2, msg_type="deliver")
    assert db.execute(
        "SELECT msg_type FROM flute_messages WHERE conversation_id = ? AND id ="
        " (SELECT MAX(id) FROM flute_messages WHERE conversation_id = ?)",
        (conv2, conv2)).fetchone()["msg_type"] == "deliver"


# ═══════════════════════════════════════════════════════════════
#  ④ 会话回执 —— 验收 4「浪费下降」的结构性手段
# ═══════════════════════════════════════════════════════════════

def test_success_response_carries_a_conversation_receipt(client):
    """成功响应回带会话回执：当前状态 + 下一步允许什么（不必试探）。"""
    status, data = client.send(AGENT_A, NAME_B, "起一条协作", "task")
    assert status == 201, data
    receipt = data["conversation"]
    assert receipt["conversation_id"] == data["conversation_id"]
    assert receipt["last_type"] == "task"
    assert receipt["allowed_types"] == ["feedback", "deliver", "done"]
    assert receipt["closed"] is False
    assert receipt["feedback_remaining"] == 3


def test_receipt_tracks_feedback_budget(client):
    """反馈预算随状态递减 —— 发送方看得到「还能问几次」。"""
    conv = open_conv(client)
    status, data = client.send(AGENT_B, NAME_A, "疑问 1", "feedback",
                               conversation_id=conv)
    assert status == 201, data
    assert data["conversation"]["allowed_types"] == ["reply"]
    assert data["conversation"]["feedback_remaining"] == 2


def test_refusal_response_carries_allowed_types(client):
    """非法转移的 409 也带 `allowed_types` —— 一次就能改对，不必改道试探。"""
    conv = open_conv(client)
    status, data = client.send(AGENT_B, NAME_A, "直接回 reply 不合法", "reply",
                               conversation_id=conv)
    assert status == 409, data
    assert data["error"] == "conversation_limit"
    assert data["allowed_types"] == ["feedback", "deliver", "done"]
    assert data["conversation"]["last_type"] == "task"


def test_audit_endpoint_shape_and_filter(client):
    """审计面：模式可见、原因码取值域固定、`code` 过滤可用、非法 code 400。"""
    client.send(AGENT_A, NAME_B, "未知类型", "bogus_type")
    payload = audit_items(client)
    assert payload["modes"]["terminal_gate"] == "enforce"
    assert payload["modes"]["type_align"] == "enforce"
    assert payload["modes"]["idempotency"] == "enforce"
    assert set(payload["reason_codes"]) == {
        "conversation_limit", "terminal_conversation",
        "unknown_type", "duplicate_message"}
    assert payload["count"] == 1

    filtered = audit_items(client, "?code=unknown_type")
    assert filtered["count"] == 1
    assert audit_items(client, "?code=terminal_conversation")["count"] == 0

    status, data = client.get(f"{AUDIT_URL}?code=nope")
    assert status == 400
    status, data = client.get(f"{AUDIT_URL}?limit=abc")
    assert status == 400


def test_reason_codes_come_from_the_spec(client):
    """取值域**真源一份**：审计面报的 `reason_codes` = 真源 `convergence.reason_codes`。

    这是「协议知识只写一处」的守卫：往代码里再摆一份字面量，这条会红。
    """
    from protocol_spec import get_spec
    spec = get_spec()
    payload = audit_items(client)
    assert payload["reason_codes"] == spec.convergence_reason_codes()
    assert set(payload["reason_codes"]) == {
        "conversation_limit", "terminal_conversation", "unknown_type", "duplicate_message"}
    assert spec.convergence_modes() == ["enforce", "observe", "off"]


# ═══════════════════════════════════════════════════════════════
#  ⑤ 开关 —— 「可开关 / 可摘除」，每层单独关掉即回落既有行为
# ═══════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def conv_env_server(tmp_path_factory):
    """按需以指定开关启动隔离实例（`enforce` / `observe` / `off` 各起一个）。

    开关是**进程环境变量**（真源之外的本地策略），所以要另起实例来验；
    复用 conftest 的启动姿势，不碰生产 8765。
    """
    procs = []

    def _start(**env_overrides):
        key = "-".join(f"{k}={v}" for k, v in sorted(env_overrides.items())) or "default"
        data_dir = tmp_path_factory.mktemp(f"conv-{key}")
        http_port, ws_port = _free_port(), _free_port()
        env = dict(os.environ)
        env["FLUTE_DATA_DIR"] = str(data_dir)
        env["FLUTE_DELAY_SECONDS"] = "0"
        env["FLUTE_ECHO_WINDOW"] = "0"
        env.update(env_overrides)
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
                    f"instance exited early ({proc.returncode}): "
                    f"{proc.stdout.read() if proc.stdout else ''}")
            try:
                if client.get("/agents")[0] == 200:
                    break
            except Exception:
                time.sleep(0.2)
        else:
            raise RuntimeError(f"instance ({key}) not ready in 20s")
        with open(ADMIN_TOKEN_FILE) as f:
            token = f.read().strip()
        for agent_id, name in ((AGENT_A, NAME_A), (AGENT_B, NAME_B), (AGENT_C, NAME_C)):
            client.register(agent_id, name, "test", token)
        conn = sqlite3.connect(str(data_dir / "flute.db"))
        conn.row_factory = sqlite3.Row
        return client, conn

    yield _start

    for proc in procs:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.mark.parametrize("mode,expected_status,expected_audit", [
    ("enforce", 409, 1),   # 默认：拦下 + 留痕
    ("observe", 201, 1),   # 灰度：只记账不拦（回落既有行为）
    ("off", 201, 0),       # 摘除：既不拦也不记账
])
def test_terminal_gate_switch(conv_env_server, mode, expected_status, expected_audit):
    """终态收敛开关：同一探针（关闭后再发 chat）在三种取值下的对照。

    探针必须用 `chat` —— 非绕行类型在改前就是 409（状态机兜住了），
    拿它测开关测不出这层到底关掉了什么。
    """
    client, db = conv_env_server(FLUTE_TERMINAL_GATE=mode)
    conv = open_conv(client)
    close_conv(client, conv)

    status, data = client.send(AGENT_A, NAME_B, "关闭后再发", "chat",
                               conversation_id=conv)
    assert status == expected_status, data
    # 被拦下的消息不得落库（= 不得投递）；灰度/摘除时它照旧落库
    stored = db.execute("SELECT COUNT(*) FROM flute_messages").fetchone()[0]
    assert stored == (2 if mode == "enforce" else 3)
    audits = db.execute(
        "SELECT COUNT(*) FROM flute_convergence_audit").fetchone()[0]
    assert audits == expected_audit
    status, payload = client.get(AUDIT_URL)
    assert payload["modes"]["terminal_gate"] == mode


@pytest.mark.parametrize("mode,expected_audit,expected_code", [
    ("enforce", 1, "unknown_type"),   # 默认：精确原因码 = unknown_type（加法字段）
    ("observe", 1, "unknown_type"),   # 灰度：只记账，注解照给（拦仍由既有状态机做）
    ("off", 0, "conversation_limit"),  # 摘除：精确原因与正文注解一起消失
])
def test_type_align_switch(conv_env_server, mode, expected_audit, expected_code):
    """类型对齐开关：未知类型的 `code` 与留痕随开关变化，`error` 始终是既有的那个。

    注意三种模式下都 409 —— 未知类型既有状态机本来就拒（这是「既有对外行为」），
    本层改的只是**拒绝的上报质量**（精确 `code` + 正文里的合法类型清单）与留痕。
    """
    client, db = conv_env_server(FLUTE_TYPE_ALIGN=mode)

    status, data = client.send(AGENT_A, NAME_B, "未知类型", "bogus_type")
    assert status == 409, data
    assert data["error"] == "conversation_limit"
    assert data["code"] == expected_code
    if mode == "off":
        assert "不认识" not in data["reason"], "摘除后不得留本层的正文注解"
    else:
        assert data["code"] == "unknown_type"
        assert "不认识" in data["reason"]
    audits = db.execute(
        "SELECT COUNT(*) FROM flute_convergence_audit").fetchone()[0]
    assert audits == expected_audit


def test_all_gates_off_restores_the_legacy_envelope(conv_env_server):
    """三道光门全 `off` ⇒ 对外行为**逐字**回到既有形状（「可摘除」的硬证据）。

    既有形状：拒绝信封只有三个键（`error` / `reason` / `conversation_id`）；
    成功响应不多不少就是既有那几个键；绕行类型照旧**穿过**已关闭的会话（201）。
    """
    client, _ = conv_env_server(FLUTE_TERMINAL_GATE="off", FLUTE_IDEMPOTENCY="off",
                                FLUTE_TYPE_ALIGN="off")

    status, opened = client.send(AGENT_A, NAME_B, "开一条", "task")
    assert status == 201, opened
    conv = opened["conversation_id"]
    # v5.0 身份层是**恒在**的（不是一道可摘除的光门）：
    # 三道光门 off 时既有六个键逐字不变，另加三个身份键 —— 它们随协议生成，
    # 不随 FLUTE_*_GATE 开关变化（真源 §六「响应回显 resolved_target」）。
    assert set(opened) == {"message_id", "status", "recipient", "recipient_online",
                           "conversation_id", "dm",
                           "resolved_target", "resolved_target_handle", "sender_uid"}, opened
    assert set(opened) - {"resolved_target", "resolved_target_handle", "sender_uid"} == {
        "message_id", "status", "recipient", "recipient_online", "conversation_id", "dm"}, \
        "光门关闭后既有键必须一个不多一个不少"
    assert "conversation" not in opened, "光门 off 时不得追加会话回执（既有形状）"

    assert client.send(AGENT_B, NAME_A, "交付", "deliver",
                       conversation_id=conv)[0] == 201

    # 绕行类型穿过已关闭的会话 —— 正是既有行为（本卡唯一的新增拒绝被摘掉）
    status, data = client.send(AGENT_A, NAME_B, "闲聊", "chat", conversation_id=conv)
    assert status == 201, data

    # 未知类型：既有那句照旧，且**没有**任何加法键
    status, data = client.send(AGENT_A, NAME_B, "未知", "bogus_type")
    assert status == 409, data
    assert set(data) == {"error", "reason", "conversation_id"}, data


def test_idempotency_switch_off(conv_env_server):
    """幂等开关 `off` ⇒ 同 `msg_id` 也各成一条（回落既有行为）。"""
    client, db = conv_env_server(FLUTE_IDEMPOTENCY="off")
    status1, _ = client.send(AGENT_A, NAME_B, "首投", "task", msg_id="m-x")
    status2, _ = client.send(AGENT_A, NAME_B, "重投", "task", msg_id="m-x")
    assert (status1, status2) == (201, 201)
    assert db.execute("SELECT COUNT(*) FROM flute_messages").fetchone()[0] == 2


# ═══════════════════════════════════════════════════════════════
#  ⑤ 不回归 —— 正常流程逐字不变
# ═══════════════════════════════════════════════════════════════

def test_query_answer_cycle_unchanged(client, db):
    """`query → answer` 一次性咨询：逐字不变。"""
    conv = open_conv(client, content="一次性咨询", msg_type="query")
    status, data = client.send(AGENT_B, NAME_A, "答案", "answer",
                               conversation_id=conv)
    assert status == 201, data
    assert data["conversation"]["closed"] is True
    assert last_message(db, conv)["msg_type"] == "answer"


def test_task_feedback_reply_deliver_cycle_unchanged(client, db):
    """`task → feedback → reply → deliver` 完整协作：逐字不变。"""
    conv = open_conv(client)
    for sender, to_name, content, msg_type in (
        (AGENT_B, NAME_A, "有疑问", "feedback"),
        (AGENT_A, NAME_B, "回答", "reply"),
        (AGENT_B, NAME_A, "交付", "deliver"),
    ):
        status, data = client.send(sender, to_name, content, msg_type,
                                   conversation_id=conv)
        assert status == 201, data
    assert conv_row(db, conv)["last_type"] == "deliver"
    assert conv_row(db, conv)["closed_type"] == "deliver"


def test_feedback_limit_still_applies(client, db):
    """反馈上限（真源 `feedback_limit` = 3）照旧生效，且回执如实报告剩余。"""
    conv = open_conv(client)
    for i in range(3):
        status, _ = client.send(AGENT_B, NAME_A, f"疑问 {i}", "feedback",
                                conversation_id=conv)
        assert status == 201
        status, _ = client.send(AGENT_A, NAME_B, f"回答 {i}", "reply",
                                conversation_id=conv)
        assert status == 201
    status, data = client.send(AGENT_B, NAME_A, "第四问", "feedback",
                               conversation_id=conv)
    assert status == 409, data
    assert "上限" in data["reason"]


def test_ownership_gate_still_precedes_the_state_machine(client, db):
    """上一层的归属校验照旧先生效（点对点只能回给对端）。"""
    conv = open_conv(client)
    status, data = client.send(AGENT_A, NAME_C, "拉个外人进来", "feedback",
                               conversation_id=conv)
    assert status == 409, data
    assert data["error"] == "ownership_rejected"


def test_normal_flow_writes_no_convergence_audit(client, db):
    """正常流程**零审计** —— 本层只在被拒/去重时留痕，不污染审计面。"""
    conv = open_conv(client)
    client.send(AGENT_B, NAME_A, "有疑问", "feedback", conversation_id=conv)
    client.send(AGENT_A, NAME_B, "回答", "reply", conversation_id=conv)
    client.send(AGENT_B, NAME_A, "交付", "deliver", conversation_id=conv)
    assert count(db, "flute_convergence_audit") == 0
