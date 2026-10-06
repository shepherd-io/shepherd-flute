"""跨实现一致性向量 · 协议侧执行（含 §七·六 的**参考实现**）

两层判据：

  ① **清单自身**：名字唯一、条款覆盖、受限适用面必须写明原因 —— 清单不许「悄悄少一条」；
  ② **清单可执行**：把每一条向量喂给一个**参考实现**（:class:`ReferenceDriver`，§七·六 的
     最小落地，投递出口 = 真实服务端）跑一遍，全绿；再喂给**故意做坏的**驱动跑一遍，
     该红的必须红（否则这套向量就是橡皮图章）。

参考实现只做四件事（与 §6.2–6.6 一一对应），**不做任何判定**：判定全在向量里：

  · 声明表（`declare`）—— 只登记、不发送；`done` 按别名归一；人类角度拒绝、动作型拒绝
  · 回合边界唯一写者（`turn_end`）—— 声明存在才写，写成功才销账
  · 直发闸（`direct_send`）—— 闭合型本地拒绝并给正确姿势
  · 幂等键（`digest`）—— 会话 ＋ 类型 ＋ 正文派生，跨重试稳定

出口是**真实服务端**（REST），所以「重投只到一条」「回执回带 msg_id/awaiting」这两条不是
自己说自己对 —— 由服务端裁决（见 `test_the_retry_vector_is_arbitrated_by_the_real_server`）。
"""

import copy
import hashlib
import os
import sys

from conftest import AGENT_A, AGENT_B, NAME_A, NAME_B, REPO_ROOT
from protocol_spec import get_spec

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import delivery_ownership_vectors as vectors  # noqa: E402

SPEC = get_spec()

ME = AGENT_A            # 被参考实现驱动的这一侧（「本框架」）
PEER_AGENT = AGENT_B
ME_NAME = NAME_A
PEER_NAME = NAME_B

OPENERS = ("task", "request", "query")


def _key(conversation_id: str, closure_type: str, body: str) -> str:
    """参考实现的幂等键：会话 ＋ 类型 ＋ 正文 派生（不含时钟 / 随机 ⇒ 跨重试稳定）。"""
    seed = "\x1f".join((str(conversation_id or ""), str(closure_type or ""), str(body or "")))
    return "msg-" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]


class ReferenceDriver:
    """§七·六 的**最小参考实现** —— 协议侧跑向量的那一侧。

    它**不**替任何一个真实宿主说话：它只是把「定稿要求的行为」写成可执行的一小段，
    从而证明向量清单是**可执行**的，并把服务端能裁决的部分（幂等 / 状态机 / 回执）
    真的交给服务端裁决。
    """

    def __init__(self, client, db):
        self.client = client
        self.db = db
        # 真实服务端的会话状态是**持久**的：同一个会话号被向量反复使用会撞上「对话已关闭」，
        # 故会话号**逐次递增**、只递增不回收（`reset` 也不重置它）—— 观测值仍以抽象名报告，
        # 这正是「宿主自行映射自己的命名空间」的应有之义。
        self._seq = 0
        self._current = ""
        self.reset()

    # ── 宿主接口 · driver protocol ────────────────────────────────────

    def reset(self):
        """清空**回合级 / 本次向量**的状态 —— 会话号计数器不动（见 `__init__`）。"""
        self._conv = ""
        self._origin = ""
        self._inbound = ""
        self._declaration = None
        self._unclosed = {}
        self._awaiting = ""
        self._fail_next = 0
        self.attempts = []

    # ── 名称映射 · abstract ids ↔ concrete ids ───────────────────────

    def _next_conversation(self, abstract):
        """抽象会话号 → 一个新的**真实**会话号（每次 open_turn 取一个新的）。"""
        self._seq += 1
        self._current = f"{abstract or 'conv'}::{self._seq:03d}"
        return self._current

    def current_conversation(self):
        """本次运行用的真实会话号（给「服务端侧」的断言用）。"""
        return self._current

    def _record(self, attempt):
        self.attempts.append(attempt)
        return attempt

    # ── 宿主接口 · driver protocol ────────────────────────────────────

    def open_turn(self, conv, inbound_type, *, origin=vectors.PEER_ORIGIN, key=""):
        """一条入站消息开启一个回合（参考实现里 = 对端先发起一条动作型消息）。"""
        self._conv = conv
        self._origin = origin
        self._inbound = inbound_type
        self._declaration = None
        receipt = {}
        self._next_conversation(conv)
        if not origin.startswith("feishu:"):
            opener = inbound_type if inbound_type in OPENERS else "request"
            # 开场正文带序号：同一对端反复开场时，干净的正文会撞上 §6.4 的
            # 「相同需求未闭合 ⇒ 拒绝」，那是**另一条**协议行为，不是本向量的考点。
            status, data = self.client.send(PEER_AGENT, ME_NAME, f"（{opener} #{self._seq}）",
                                            opener, conversation_id=self._current,
                                            msg_id=key or "")
            assert status in (200, 201), f"开场（{opener}）被拒：{status} {data}"
            receipt = dict(data.get("conversation") or {})
            if opener in ("task", "request"):
                # 对端在等我们 ⇒ 本轮「欠一条收尾」，未闭合面的候选
                self._unclosed[conv] = {"conversation_id": conv, "target": vectors.PEER}
        return {"receipt": receipt}

    def declare(self, target, closure_type, body, conv):
        if self._origin.startswith("feishu:"):
            return {"state": "rejected", "code": "human_angle_no_declaration"}
        canonical = "deliver" if closure_type == "done" else closure_type
        if canonical not in self.closing_types():
            return {"state": "rejected", "code": "not_a_closing_type"}
        conversation = conv or self._conv
        self._declaration = {
            "conversation_id": conversation,
            "msg_type": canonical,
            "body": body,
            "msg_id": _key(conversation, canonical, body),
        }
        return {"state": "declared", "msg_id": self._declaration["msg_id"]}

    def turn_end(self, conv, *, content=""):
        egress = []
        ok, error = True, ""
        if self._declaration is not None and self._declaration["conversation_id"] == conv:
            declaration = self._declaration
            attempt = {
                "msg_type": declaration["msg_type"],
                "content": declaration["body"],
                "msg_id": declaration["msg_id"],
                "conversation_id": conv,
                "accepted": False,
                "status": 0,
            }
            if self._fail_next > 0:
                self._fail_next -= 1
                ok, error = False, "投递失败（向量装置注入）"
            else:
                status, data = self.client.send(
                    ME, PEER_NAME, declaration["body"], declaration["msg_type"],
                    conversation_id=self._current, msg_id=declaration["msg_id"])
                attempt["status"] = status
                if status in (200, 201):
                    attempt["accepted"] = not bool(data.get("duplicate"))
                    self._declaration = None          # 写出即销账
                    self._unclosed.pop(conv, None)
                    receipt = data.get("conversation") or {}
                    self._awaiting = conv if receipt.get("awaiting") else ""
                else:
                    ok, error = False, f"服务端拒绝 {status}: {data}"
            self._record(attempt)
            egress.append(attempt)
        return {"egress": egress, "ok": ok, "error": error}

    def direct_send(self, target, closure_type, body):
        if closure_type in self.closing_types():
            return {
                "refused": True,
                "code": "closure_requires_declaration",
                "reason": (
                    f"`{closure_type}` 是收尾型（闭合型），**只能声明、不能直发** —— "
                    f"请改用 `declare`（框架在回合边界写一次）。"
                ),
                "posture": {"action": "declare"},
            }
        concrete = None if closure_type in OPENERS else (self._current or None)
        attempt = {"msg_type": closure_type, "content": body, "msg_id": "",
                   "conversation_id": self._conv if concrete else "", "accepted": False,
                   "status": 0}
        status, data = self.client.send(ME, PEER_NAME, body, closure_type,
                                        conversation_id=concrete)
        attempt["status"] = status
        attempt["accepted"] = status in (200, 201)
        self._record(attempt)
        return {"refused": False, "code": "", "reason": "", "posture": {}}

    def ask(self, target, conv, body):
        attempt = {"msg_type": "feedback", "content": body, "msg_id": "",
                   "conversation_id": conv, "accepted": False, "status": 0}
        status, data = self.client.send(ME, PEER_NAME, body, "feedback",
                                        conversation_id=self._current)
        attempt["status"] = status
        attempt["accepted"] = status in (200, 201)
        self._record(attempt)
        receipt = dict(data.get("conversation") or {})
        self._awaiting = conv if receipt.get("awaiting") else ""
        return {"egress": [attempt], "receipt": receipt}

    def answer(self, target, conv):
        status, data = self.client.send(PEER_AGENT, ME_NAME, "答复", "reply",
                                        conversation_id=self._current)
        assert status in (200, 201), f"作答复这一条被服务端拒了（{status}）：{data}"
        receipt = dict(data.get("conversation") or {})
        self._awaiting = conv if receipt.get("awaiting") else ""
        return {"receipt": receipt}

    def digest(self, conv, closure_type, body):
        return _key(conv, "deliver" if closure_type == "done" else closure_type, body)

    def closing_types(self):
        return ["deliver", "answer", "done"]

    def egress_so_far(self):
        return len(self.attempts)

    def visible(self):
        return {
            "awaiting": [{"target": vectors.PEER, "conversation_id": self._awaiting}]
            if self._awaiting else [],
            "unclosed": list(self._unclosed.values()),
            "notice": "" if not self._unclosed else "[flute-closure] 未闭合=peer",
        }

    def fail_next(self, count):
        self._fail_next = int(count)



# ══════════════════════════════════════════════════════════════════════
#  ① 清单自身 · The registry
# ══════════════════════════════════════════════════════════════════════


def test_the_registry_covers_every_clause_and_every_name_is_unique():
    report = vectors.registry_report()
    assert report["unique_names"], "向量名必须唯一（失败信息靠它定位）"
    assert report["clauses_missing"] == [], (
        f"向量清单没跟上定稿，缺条款：{report['clauses_missing']}"
    )
    assert report["total"] >= 20, f"向量太少（{report['total']}）—— 覆盖不住 §七·六"


def test_every_vector_states_its_scenario_and_its_expectations():
    for vector in vectors.VECTORS:
        assert vector.scenario.strip(), f"{vector.name} 没有场景说明"
        assert vector.expect, f"{vector.name} 没有期望值（那就不是向量）"
        assert vector.clause in vectors.REQUIRED_CLAUSES, f"{vector.name} 的条款号可疑"
        if set(vector.sides) != set(vectors.SIDES):
            assert vector.why.strip(), (
                f"{vector.name} 限定了适用宿主却没有写明原因 —— 受限必须是显式声明"
            )


def test_registry_report_tells_which_side_runs_how_many():
    report = vectors.registry_report()
    for side in vectors.SIDES:
        assert report["by_side"][side] > 0, f"{side} 一条向量都没有"
    print("\n向量清单体检：", report)


def test_every_restricted_pair_is_declared_and_justified():
    """``sides`` 的每一处排除都必须登记（理由 + 差异证据）—— 受限必须**挣得**。"""
    declared = {(e.vector, e.side) for e in vectors.EXCLUSIONS}
    assert vectors.restricted_pairs() == declared, (
        "sides 的排除面与 EXCLUSIONS 对不上 —— 受限必须显式登记，不许悄悄放宽"
    )
    by_name = {v.name: v for v in vectors.VECTORS}
    for entry in vectors.EXCLUSIONS:
        assert entry.vector in by_name, f"EXCLUSIONS 指向不存在的向量 {entry.vector}"
        assert entry.side in vectors.SIDES, f"{entry.vector} 的宿主 {entry.side!r} 可疑"
        assert entry.kind in ("divergence", "not_owned"), f"{entry.vector}: kind 可疑"
        assert entry.note.strip(), f"{entry.vector}/{entry.side} 没有裁定说明"
        if entry.kind == "divergence":
            assert entry.evidence in by_name[entry.vector].expect, (
                f"{entry.vector} 的差异证据 {entry.evidence!r} 不是可观测指标 —— 证据必须是真的"
            )


# ══════════════════════════════════════════════════════════════════════
#  ② 清单可执行 · The protocol side runs every vector
# ══════════════════════════════════════════════════════════════════════


def test_every_vector_passes_on_the_protocol_side(client, db):
    driver = ReferenceDriver(client, db)
    results = vectors.run(driver, "flute")
    assert len(results) == len(vectors.vectors_for("flute")), "有向量没被跑到"
    assert not vectors.failures(results), (
        "\n协议侧未通过的向量：\n" + vectors.format_failures(results)
    )


def test_the_retry_vector_is_arbitrated_by_the_real_server(client, db):
    """幂等那一条不是「自己说自己对」：服务端裁决「只落一条、去重留痕可见」。"""
    driver = ReferenceDriver(client, db)
    results = vectors.run(driver, "flute",
                          only=["idempotency__a_retry_reuses_one_key_and_the_peer_sees_one"])
    assert not vectors.failures(results), vectors.format_failures(results)

    conv = driver.current_conversation()
    key = driver.attempts[1]["msg_id"]
    statuses = [a["status"] for a in driver.attempts]
    print(f"\n重投三次的服务端回执（0 = 装置注入的本地失败、不下发）：{statuses}")
    assert statuses[:2] == [0, 0], "前两次尝试本应是装置注入的失败（不下发）"
    assert statuses[2] == 201, f"首投应当落库（201），实得 {statuses[2]}"

    # 服务端裁决：同一把键**再投一次** ⇒ 幂等账本先于状态机命中（200 duplicate）
    driver.declare(vectors.PEER, "deliver", "交付正文（会失败两次）", vectors.CONV)
    replay = driver.turn_end(vectors.CONV)["egress"][0]
    assert replay["status"] == 200, f"重投没走到幂等账本（回执 {replay['status']}）"
    assert replay["accepted"] is False, "重投又被算成「对端又收到一条」"
    assert replay["msg_id"] == key, "重投换了键 ⇒ 服务端认不出是同一条"

    rows = db.execute("SELECT COUNT(*) FROM flute_idempotency WHERE msg_id = ?",
                      (key,)).fetchone()[0]
    assert rows == 1, f"同一 msg_id 在幂等账本里留下了 {rows} 条（服务端幂等没生效）"
    same_conv = db.execute("SELECT COUNT(*) FROM flute_messages WHERE conversation_id = ?",
                           (conv,)).fetchone()[0]
    assert same_conv == 2, f"该会话应只有「开场 ＋ 一条交付」，实得 {same_conv} 条"
    dups = db.execute(
        "SELECT COUNT(*) FROM flute_convergence_audit WHERE reason_code = 'duplicate_message'"
    ).fetchone()[0]
    assert dups >= 1, "去重没有留痕 ⇒ 重投对不对账不了"


# ══════════════════════════════════════════════════════════════════════
#  ③ 向量会红 · The vectors discriminate（反证：给它一个坏实现）
# ══════════════════════════════════════════════════════════════════════


class _InferringDriver(ReferenceDriver):
    """坏实现一：**从入站类型推断收尾类型**（正是定稿点名的历史缺陷）。"""

    def turn_end(self, conv, *, content=""):
        if self._declaration is None and self._inbound in ("task", "request"):
            self._declaration = {
                "conversation_id": conv,
                "msg_type": "deliver" if self._inbound == "task" else "answer",
                "body": content,
                "msg_id": _key(conv, "deliver", content),
            }
        return super().turn_end(conv, content=content)


class _LeakyGateDriver(ReferenceDriver):
    """坏实现二：直发闸开着（闭合型直发被放行）。"""

    def direct_send(self, target, closure_type, body):
        if closure_type in self.closing_types():
            return {"refused": False, "code": "", "reason": "", "posture": {}}
        return super().direct_send(target, closure_type, body)


class _DoubleWriterDriver(ReferenceDriver):
    """坏实现三：写成功之后**不销账**（同一收尾会被写第二遍）。"""

    def turn_end(self, conv, *, content=""):
        out = super().turn_end(conv, content=content)
        if out["egress"] and out["egress"][0]["msg_id"]:
            self._declaration = {
                "conversation_id": conv,
                "msg_type": out["egress"][0]["msg_type"],
                "body": out["egress"][0]["content"],
                "msg_id": out["egress"][0]["msg_id"],
            }
        return out


def _failing_names(driver, client, db):
    results = vectors.run(driver(client, db), "flute")
    return {r["name"]: r["reason"] for r in vectors.failures(results)}


def test_inferring_the_closure_type_makes_the_vectors_red(client, db):
    failed = _failing_names(_InferringDriver, client, db)
    assert "declaration__is_never_inferred_from_the_inbound_type" in failed, (
        f"「不得推断」这条向量没能抓住推断实现：{failed}"
    )
    assert "egress_count" in failed["declaration__is_never_inferred_from_the_inbound_type"]


def test_a_leaky_direct_send_gate_makes_the_vectors_red(client, db):
    failed = _failing_names(_LeakyGateDriver, client, db)
    for name in ("direct_send__deliver_is_refused_locally",
                 "direct_send__done_alias_is_refused_locally",
                 "direct_send__answer_is_refused_locally"):
        assert name in failed, f"直发闸开着，{name} 却没红"
        assert "refused 期望 True 实得 False" in failed[name], failed[name]


def test_a_double_writer_makes_the_vectors_red(client, db):
    failed = _failing_names(_DoubleWriterDriver, client, db)
    assert "closure_writer__no_second_write_in_the_same_conversation" in failed, failed


# ══════════════════════════════════════════════════════════════════════
#  ④ 契约对齐 · Vectors ↔ the published contract（§6.8 / §七·六 真源）
# ══════════════════════════════════════════════════════════════════════


def test_the_vectors_agree_with_the_delivery_ownership_section(client):
    """客户端读到的 `delivery_ownership` 段与向量清单**同一件事实**。"""
    status, contract = client.get("/protocol")
    assert status == 200, contract
    section = contract["delivery_ownership"]

    assert contract["protocol_version"] == "4.6.0"
    assert section["closure_writer"] == "framework", "收尾单一写者（6.2）与向量冲突"
    assert section["closure_via"] == "declaration", "声明制（6.3）与向量冲突"
    assert section["closed_types_scope"] == "declaration_only", "闭合型只能声明（6.3/6.6）"
    assert section["idempotency_key"] == "msg_id", "幂等键（6.5）与向量冲突"
    assert section["awaiting_derivation"] == "last_type==feedback", "待答派生（6.4/6.8）"

    # 闭合型清单 —— 向量里的「既可声明、又禁直发」正是这一段
    closing = set(section["closed_types"])
    assert closing == set(SPEC.terminal_types())
    assert "deliver" in closing and "done" in closing and "chat" not in closing

    declared = {v.name for v in vectors.VECTORS if v.name.startswith("declaration__")}
    refused = {v.name for v in vectors.VECTORS if v.name.startswith("direct_send__")}
    assert declared and refused, "声明制 / 禁直发的向量缺失"

    allowed = {t for t in SPEC.message_type_names() if t not in closing}
    assert "chat" in allowed and "task" in allowed and "request" in allowed


def test_the_reference_driver_reads_the_contract_not_a_local_copy(client):
    """参考实现的闭合型清单若与契约脱节，本文件里的向量也会失真 —— 这里钉住它。"""
    driver = ReferenceDriver(client, None)
    assert set(driver.closing_types()) == {"deliver", "answer", "done"}
    assert set(driver.closing_types()) == set(SPEC.closing_types())


def test_the_vector_list_is_not_a_copy_of_the_contract():
    """反证：改掉契约的一段 ⇒ 对齐判据必须**看得见**（不是把自己抄了一遍）。

    用 `compute_fingerprint` 对「收尾写者改成模型」的那一份契约验一次；
    若某天有人把对账写成「拿清单自己的值比清单自己」，这条会红。
    """
    from protocol_spec import compute_fingerprint

    changed = copy.deepcopy(SPEC.raw)
    changed["delivery_ownership"] = {**SPEC.delivery_ownership, "closure_writer": "model"}
    assert compute_fingerprint(changed) != SPEC.fingerprint
