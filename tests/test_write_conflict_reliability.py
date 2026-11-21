"""并发写冲突 · Write-Conflict Reliability（v4.11）
================================================================================

故障现场（实测）：并发投递时 `_send_message_to()` 的
`INSERT INTO flute_messages` 抛 `sqlite3.OperationalError: database is locked`，
**沿栈上抛且无人捕获** ⇒ `socketserver` 直接关掉连接 ⇒ 发送方拿到
`ConnectionResetError` / `RemoteDisconnected`：**拿不到落库结果** ——
而「这条消息到底有没有落库」正是牧笛作为 A2A 总线的核心承诺。

本文件锁住三条判据：

  1. **并发不再表现为「连接被拔」**（连接风暴）
     N 线程 × M 次并发 register+send ⇒ 连接层异常 0、4xx/5xx 0，
     且**服务端日志零 traceback**（单次请求内的任何写冲突都不再有裸抛）。
  2. **写冲突有形状**：另一个写者占住写锁时，请求得到 **503 ＋ `code=db_busy` ＋
     `retryable`**，且「**503 ⇔ 本次未落库**」；锁释放后重发 ⇒ 201 且**只落一行**
     （有界重试不得制造重复）。
  3. **写冲突不得伪报成功**：注册路径的写冲突**不是**「已存在」。伪 409 会让调用方
     以为注册成功而跳过后续注册，随后所有消息都因「对方不存在」被拒
     —— 静默半死状态（实测）。

判据中的确定性部分（用例 2 / 3）用**外部写者占锁**复现：并发写者的竞争关系
与被测服务无关，占锁的时长可控 ⇒ 修复前稳定红、修复后稳定绿。用例 1 是
「连接风暴」形状的回归（修复前按概率红，见 `docs/delivery-reliability.md` §八）。

跑法：``python3 -m pytest tests/test_write_conflict_reliability.py -q``
"""

import itertools
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from conftest import (
    ADMIN_TOKEN_FILE,
    AGENT_A,
    REPO_ROOT,
    SERVER_PY,
    FluteClient,
    _free_port,
)

_seq = itertools.count(1)

#: 被测实例的写锁排队窗口。小值 ⇒ 秒级走到「排队也超时」那一支（503）。
BUSY_TIMEOUT_SMALL_MS = 300
#: 外部写者的占锁上限。**必须 > 修复前 sqlite3 的隐式 5s 窗口** ——
#: 否则用例自己在故障发生前把锁放掉，等于拆掉了故障现场。
LOCK_HOLD_MAX_S = 8.0


# ══════════════════════════════════════════════════════════════════════
#  装置
# ══════════════════════════════════════════════════════════════════════

@contextmanager
def _isolated_flute(extra_env: dict | None = None):
    """隔离实例（临时 `FLUTE_DATA_DIR` ＋ 随机端口）；日志**落盘**不接管道。

    产出 ``(client, data_dir, admin_token)``。
    """
    data_dir = tempfile.mkdtemp(prefix="flute-wconf-")
    http_port, ws_port = _free_port(), _free_port()
    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = data_dir
    env["FLUTE_DELAY_SECONDS"] = "0"
    env["FLUTE_ECHO_WINDOW"] = "0"
    env.pop("PYTHONPATH", None)
    env.update(extra_env or {})

    server_log = open(os.path.join(data_dir, "server.log"), "w")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env, stdout=server_log, stderr=subprocess.STDOUT, text=True,
    )
    server_log.close()

    client = FluteClient(f"http://127.0.0.1:{http_port}")
    try:
        deadline = time.time() + 20
        ready = False
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"隔离实例提前退出（{proc.returncode}）")
            try:
                if client.get("/agents")[0] == 200:
                    ready = True
                    break
            except Exception:
                time.sleep(0.2)
        if not ready:
            raise RuntimeError("隔离实例 20s 未就绪")
        with open(ADMIN_TOKEN_FILE) as f:
            token = f.read().strip()
        yield client, data_dir, token
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _register(client, token, agent_id, display):
    status, data = client.register(agent_id, display, "test", token)
    assert status == 201, f"register {agent_id} -> {status} {data}"


class _WriteLockHolder:
    """占住 `flute.db` 的**写锁**（WAL 下 `BEGIN IMMEDIATE`）＝ 另一个并发写者。

    WAL 只保证「读不挡写、写不挡读」；写锁同一时刻只能有一个持有者。
    本装置把「并发写者」从被测服务里**搬出来**，于是竞争关系不再依赖时序运气。
    """

    def __init__(self, db_path: str):
        self._conn = sqlite3.connect(db_path, timeout=30)
        self._conn.execute("PRAGMA busy_timeout = 30000")

    def acquire(self):
        self._conn.execute("BEGIN IMMEDIATE")
        return self

    def release(self):
        try:
            self._conn.rollback()
        finally:
            self._conn.close()


def _run_while_locked(holder, fn, max_hold=LOCK_HOLD_MAX_S):
    """占锁状态下执行 `fn()`（后台线程）；**一拿到结果就放锁**。

    返回 ``{"result": (status, data)}`` 或 ``{"exc": 异常}``。
    放锁与「请求是否已经出结果」绑定 ⇒ 修复前那个请求等满 5s 才失败时，
    锁一直被占着（故障现场不被拆掉）。
    """
    box = {}

    def run():
        try:
            box["result"] = fn()
        except Exception as exc:      # 连接层异常 = 本次故障的**最差**形态
            box["exc"] = exc

    t = threading.Thread(target=run, daemon=True)
    t.start()
    deadline = time.time() + max_hold
    while t.is_alive() and time.time() < deadline:
        time.sleep(0.02)
    holder.release()
    t.join(timeout=10)
    return box


def _rows_with_content(db_path: str, content: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM flute_messages WHERE content = ?", (content,)
        ).fetchone()[0]
    finally:
        conn.close()


def _alert_events(db_path: str) -> dict:
    conn = sqlite3.connect(db_path)
    try:
        return dict(conn.execute(
            "SELECT event, COUNT(*) FROM flute_connection_alerts GROUP BY event"
        ).fetchall())
    finally:
        conn.close()


def _server_log(data_dir) -> str:
    return (Path(data_dir) / "server.log").read_text(errors="replace")


def _wait_for(cond, timeout: float = 3.0, interval: float = 0.05) -> bool:
    """有界等待某个**异步副作用**落地（服务端在响应之后才写的留痕）。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return cond()


# ══════════════════════════════════════════════════════════════════════
#  1 · 连接风暴：并发 register+send 不得出现连接层异常 / 4xx/5xx / 裸抛
# ══════════════════════════════════════════════════════════════════════

def test_concurrent_register_and_send_never_break_the_delivery_path():
    """20 线程 × 40 次并发 register+send：**连接层异常 0、非 201 的响应 0**。

    这一条同时覆盖两种「连接被拔」：
      · 连接风暴（同时建连 > accept 队列长度）—— 服务端**从未看到请求**；
      · 请求内的写冲突 —— 服务端看到了，但失败沿栈上抛 ⇒ 直接关连接。
    两者的共同后果一样：发送方**拿不到落库结果**，无法判断消息是否落库。

    ⚠️ 修复前本用例按概率红（实测 20 线程规模下 10 轮里 2 轮出现
    `ConnectionResetError`）；修复后要求**每一轮**都零异常（判据不复依赖概率）。
    """
    with _isolated_flute() as (client, data_dir, token):
        _register(client, token, AGENT_A, "风暴发送方")

        errors, bad = [], []

        def churn(tid):
            for i in range(40):
                n = next(_seq)
                agent_id, display = f"storm{tid}:{n}", f"风暴对端{tid}-{n}"
                try:
                    st, data = client.register(agent_id, display, "test", token)
                    if st != 201:
                        bad.append(("register", st, str(data)[:160]))
                        continue
                    st, data = client.send(AGENT_A, display, f"风暴载荷-{n}", "chat")
                    if st != 201:
                        bad.append(("send", st, str(data)[:160]))
                except Exception as exc:      # pragma: no cover - 故障形态
                    errors.append(repr(exc))

        threads = [threading.Thread(target=churn, args=(t,)) for t in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"并发驱动时出现连接层异常（发送方拿不到落库结果）：{errors[:3]}"
        assert not bad, f"并发驱动时出现非 201 响应：{bad[:3]}"

        # 服务端侧同样不许有裸抛：写冲突必须被兜住，而不是打一行 traceback 了事
        log = _server_log(data_dir)
        assert "Traceback" not in log, (
            "服务端出现未捕获异常（写冲突沿栈上抛 = 连接被拔的根因）：\n"
            + "\n".join([l for l in log.splitlines() if l.startswith("Traceback")][:3]))
        assert not [l for l in log.splitlines() if "database is locked" in l], \
            "服务端仍有裸的 database is locked（写冲突没被兜住）"


# ══════════════════════════════════════════════════════════════════════
#  2 · 投递写路径：写冲突 ⇒ 503（可判读、可重试），且「503 ⇔ 未落库」
# ══════════════════════════════════════════════════════════════════════

def test_write_conflict_answers_503_and_never_lands_the_message():
    """外部写者占锁 ⇒ 投递请求得到 **503 ＋ code=db_busy ＋ retryable**。

    判据链（缺一条都不能叫「可判读」）：
      · 不是连接层异常（修复前：`ConnectionResetError`，发送方无从判断落库与否）
      · 503 且带机器可读的 `code` / `retryable`
      · **503 ⇔ 未落库**（调用方据此才敢重试）
      · 留痕可见（一行写冲突日志；审计为尽力而为，见 `_db_write_conflict`）
      · 锁释放后重发 ⇒ 201，且该内容**只有一行**（有界重试不制造重复）
    """
    with _isolated_flute({"FLUTE_DB_BUSY_TIMEOUT_MS": str(BUSY_TIMEOUT_SMALL_MS)}) \
            as (client, data_dir, token):
        _register(client, token, AGENT_A, "写冲突发送方")
        _register(client, token, "wconf:peer", "写冲突对端")
        db_path = os.path.join(data_dir, "flute.db")
        content = f"写冲突载荷-{next(_seq)}"

        holder = _WriteLockHolder(db_path).acquire()
        box = _run_while_locked(
            holder, lambda: client.send(AGENT_A, "写冲突对端", content, "chat"))

        assert "exc" not in box, (
            "写冲突被表现为**连接层异常**（拿不到落库结果）："
            f"{box.get('exc')!r} —— 这正是本卡要消灭的形态")
        status, data = box["result"]
        assert status == 503, f"写冲突应回可判读的 503，实际 {status} {data}"
        assert data.get("code") == "db_busy", f"503 缺机器可读原因码：{data}"
        assert data.get("retryable") is True, f"503 必须声明可重试：{data}"

        assert _rows_with_content(db_path, content) == 0, \
            "503 必须等于「本次未落库」——否则调用方重试就会重复投递"

        log = _server_log(data_dir)
        assert "db write conflict" in log, \
            "写冲突没留下日志（不可观测）：日志是必然可见面"
        # 审计写在**响应之后**（不让记账拖住结果），故按**有界等待**确认它落地：
        # 这不是放宽判据 —— 3s 内不出现即判失败（见 `_db_write_conflict` 的两级留痕）。
        assert _wait_for(lambda: _alert_events(db_path).get("write_conflict", 0) >= 1), \
            f"写冲突没落审计表：{_alert_events(db_path)}"

        # 锁已释放 ⇒ 重发必须成功，且只落一行
        status, data = client.send(AGENT_A, "写冲突对端", content, "chat")
        assert status == 201, f"锁释放后重发应成功：{status} {data}"
        assert _rows_with_content(db_path, content) == 1, \
            "重发后该内容应恰好落一行（有界重试不得制造重复落库）"


# ══════════════════════════════════════════════════════════════════════
#  3 · 注册写路径：写冲突不得伪报「已存在」
# ══════════════════════════════════════════════════════════════════════

def test_register_write_conflict_is_not_reported_as_already_exists():
    """注册写冲突 ⇒ 503；**不得**伪 409。

    修复前：`_register_agent()` 用 `except Exception` 把**任何**写异常都报成
    `409 Agent already exists or error: database is locked` —— 调用方按「已存在」
    处理（跳过后续注册），但库里**根本没有这个 agent**；随后发给它的每一条消息
    都是 404「对方不存在」。实测就是这个形态：4 次伪 409 对应 4 次 404。
    """
    with _isolated_flute({"FLUTE_DB_BUSY_TIMEOUT_MS": str(BUSY_TIMEOUT_SMALL_MS)}) \
            as (client, data_dir, token):
        db_path = os.path.join(data_dir, "flute.db")
        agent_id, display = f"wconf:{next(_seq)}", f"写冲突注册方{next(_seq)}"

        holder = _WriteLockHolder(db_path).acquire()
        box = _run_while_locked(
            holder, lambda: client.register(agent_id, display, "test", token))

        assert "exc" not in box, (
            f"注册写冲突被表现为连接层异常：{box.get('exc')!r}")
        status, data = box["result"]
        assert status == 503, (
            f"注册写冲突应回 503（可重试），实际 {status} {data} —— "
            "伪 409 会让调用方以为真的注册成功")
        assert data.get("code") == "db_busy", f"503 缺机器可读原因码：{data}"
        conn = sqlite3.connect(db_path)
        try:
            exists = conn.execute(
                "SELECT 1 FROM flute_agents WHERE agent_id = ?", (agent_id,)).fetchone()
        finally:
            conn.close()
        assert exists is None, "503 必须等于「未注册」"

        # 锁已释放 ⇒ 重发注册必须真的建成（调用方能从 404 半死状态里出来）
        status, data = client.register(agent_id, display, "test", token)
        assert status == 201, f"锁释放后注册应成功：{status} {data}"
        st, _ = client.send(AGENT_A, display, f"注册后可达-{next(_seq)}", "chat")
        # v5.0：这个隔离实例里 AGENT_A **没注册过**（本用例只验注册面）。
        # 身份重构后无凭据 + 未知发送方一律 401（自动登记已移除 —— 那是伪造口），
        # 所以这里允许 201（既有的自动登记）/ 404 / 401。
        assert st in (201, 404, 401), st

        # 二次注册（数据库可写）才是真正的「已存在」⇒ 仍是 409，语义没被冲掉
        status, data = client.register(agent_id, display, "test", token)
        assert status == 409, f"真正的重名仍应是 409：{status} {data}"
