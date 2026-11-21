"""日志规范统一 · Logging convention（v4.9）
================================================================================

约定真源：``docs/delivery-reliability.md`` §六「日志约定」。

  * **出口只有一个** —— 连接层日志一律走 ``_ws_log()``（stderr ＋ 立即 flush）
  * **前缀规范** —— ``[flute]`` / ``[flute][WARN]`` / ``[flute][ERROR]`` / ``[flute][debug]``
  * **级别判据** —— **事件驱动**（出错／状态变化）常驻输出；**流水驱动**
    （每条投递、队列长度、空闲巡检、延迟队列推送）收敛为 debug 级、**默认关**
  * **开关** —— ``FLUTE_LOG_DEBUG=1`` 打开流水行（排查用），只影响日志、不影响投递

验收（对应卡片 1–3）：

  1. **零调试前缀残留** —— 静态扫描（短横线开关／方括号调试后缀）⇒ 零命中
  2. **前缀统一** —— 失联期告警行前缀为 ``[flute][WARN]``
  3. **流水行不再常驻** —— 默认实例的日志里零 ``queued to`` / ``pushing to``；
     同一批流量在 ``FLUTE_LOG_DEBUG=1`` 实例上**才**出现（对照取证）
  4. **降级的是日志不是账** —— 关掉流水行后，消息该 pending 仍 pending（投递未受影响）

跑法：``python3 -m pytest tests/test_log_convention.py -q``
"""

import itertools
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from conftest import (
    AGENT_A,
    REPO_ROOT,
    FluteClient,
    SERVER_PY,
    _free_port,
)

_seq = itertools.count(1)
_fresh = itertools.count(1)

#: 被禁的调试前缀：短横线开关 与 方括号调试后缀。
#: ⚠️ 只以正则形式书写（不写字面样本）——字面样本本身就会被提交前的红线扫描拦下。
FORBIDDEN_PREFIX = re.compile(r"[-]dbg|\[dbg\]")

#: 静态扫描范围：本服务对外可见的代码与文档（不含 ``scripts/`` —— 红线脚本里
#: 的**自测样本**带行内豁免，属合法存在）。
def _scan_targets() -> list:
    root = Path(REPO_ROOT)
    return ([root / "server.py", root / "README.md"]
            + sorted((root / "docs").glob("*.md"))
            + sorted((root / "tests").glob("*.py")))


def _content(tag: str) -> str:
    return f"{tag}-{next(_seq)}"


def _wait(cond, timeout: float = 8.0, interval: float = 0.1) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def _log_lines(data_dir, needle: str) -> list:
    """隔离实例日志里含 ``needle`` 的行（夹具已把服务端输出落盘）。"""
    try:
        text = (Path(data_dir) / "server.log").read_text(errors="replace")
    except OSError:
        return []
    return [l for l in text.splitlines() if needle in l]


def _register(client, admin_token: str, agent_id: str, display: str) -> None:
    status, data = client.register(agent_id, display, "test", admin_token)
    assert status in (201, 409), data


def _delivery_status(data_dir, msg_id):
    conn = sqlite3.connect(os.path.join(str(data_dir), "flute.db"))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT delivery_status FROM flute_messages WHERE id = ?", (msg_id,)
        ).fetchone()
        return row["delivery_status"] if row else None
    finally:
        conn.close()


# ══════════════════════════════════════════════════════════════════════
#  1 · 静态：零调试前缀残留（卡片验收 1）
# ══════════════════════════════════════════════════════════════════════

def test_no_debug_prefix_residue():
    """全仓（代码 ＋ 文档）无「短横线 / 方括号」式调试前缀。"""
    hits = []
    for path in _scan_targets():
        for n, line in enumerate(path.read_text(encoding="utf-8",
                                                errors="replace").splitlines(), 1):
            if FORBIDDEN_PREFIX.search(line):
                hits.append(f"{path.relative_to(REPO_ROOT)}:{n}: {line.strip()}")
    assert not hits, "仍有调试前缀残留：\n" + "\n".join(hits)


def test_stderr_has_single_outlet():
    """出口只有一个：``stderr.write`` 只允许出现在 ``_ws_log()`` 体内（§6.1）。

    否则前缀 / flush / 级别就散在多处，规范无从落地。
    """
    lines = Path(REPO_ROOT, "server.py").read_text(encoding="utf-8").splitlines()
    start = next(i for i, l in enumerate(lines) if l.startswith("def _ws_log("))
    end = start + 1
    while end < len(lines) and not re.match(r"^(def|class) ", lines[end]):
        end += 1
    outside = [i + 1 for i, l in enumerate(lines)
               if "stderr.write" in l and not (start <= i < end)]
    assert not outside, f"这些行绕过 _ws_log 直写 stderr：{outside}"
    assert any("stderr.write" in l for l in lines[start:end]), \
        "_ws_log 体内应有唯一那处 stderr.write"


def test_convention_is_documented():
    """约定入文档（卡片验收 5）：既有文档里补一小节，不新建整份规范。"""
    doc = Path(REPO_ROOT, "docs/delivery-reliability.md").read_text(encoding="utf-8")
    assert "日志约定" in doc, "docs/delivery-reliability.md 缺「日志约定」小节"
    for token in ("_ws_log()", "FLUTE_LOG_DEBUG", "[flute][WARN]", "事件驱动"):
        assert token in doc, f"「日志约定」小节缺要素：{token}"
    assert "FLUTE_LOG_DEBUG" in Path(REPO_ROOT, "README.md").read_text(encoding="utf-8"), \
        "README 缺指向日志约定的入口行"


# ══════════════════════════════════════════════════════════════════════
#  2 · 运行时：默认实例 —— 告警升 WARN、流水行不落日志（验收 2 / 3）
# ══════════════════════════════════════════════════════════════════════

def test_warn_prefix_and_pipeline_lines_silent_by_default(client, admin_token, flute):
    """无连接投一条 ⇒ 看得见的是 ``[flute][WARN] … NO QUEUE``；
    流水行（``queued to`` / ``pushing to`` / ``sent #``）默认**零输出**。
    """
    n = next(_fresh)
    agent_id, display = f"logconv:{n}", f"日志规范对端{n}"
    _register(client, admin_token, agent_id, display)

    status, data = client.send(AGENT_A, display, _content("日志"), "chat")
    assert status == 201, data

    data_dir = Path(flute[1]).parent
    assert _wait(lambda: _log_lines(data_dir, f"NO QUEUE for {agent_id}")), \
        "失联期告警行缺失（首次必须看得见）"

    warn = _log_lines(data_dir, f"NO QUEUE for {agent_id}")
    assert len(warn) == 1, f"同一失联期只应有 1 行：{warn}"
    assert warn[0].startswith("[flute][WARN] "), f"前缀应为 [flute][WARN]：{warn[0]}"

    # 流水行：同一 agent 的处理过程**默认不落日志**
    for noise in ("queued to", "pushing to", "sent #", "idle 30s"):
        assert not [l for l in _log_lines(data_dir, noise) if agent_id in l], \
            f"流水行「{noise}」不该在默认实例里出现：{_log_lines(data_dir, noise)}"

    # 默认实例整份日志都不该有 debug 级行（除非外部环境刻意打开了开关）
    if os.environ.get("FLUTE_LOG_DEBUG", "0") in ("0", "", "false", "False"):
        text = (data_dir / "server.log").read_text(errors="replace")
        assert "[flute][debug]" not in text, "默认实例不该输出 debug 级行"


# ══════════════════════════════════════════════════════════════════════
#  3 · 运行时：开关打开 —— 同一批流量才有流水行（对照取证，验收 3）
# ══════════════════════════════════════════════════════════════════════

def test_debug_switch_turns_pipeline_lines_on(admin_token):
    """``FLUTE_LOG_DEBUG=1`` 的隔离实例：同一投递路径出现 ``[flute][debug]`` 流水行。

    与用例 2 是同一场景，只有开关不同 ⇒ 证明「默认看不到」确实由本级开关收敛，
    而不是这些行**根本不存在**（避免用「删掉日志」冒充「收敛日志」）。
    """
    proc, (client, data_dir) = _boot_isolated({"FLUTE_LOG_DEBUG": "1"})
    try:
        n = next(_fresh)
        agent_id, display = f"logdbg:{n}", f"调试开关对端{n}"
        _register(client, admin_token, agent_id, display)
        _register(client, admin_token, AGENT_A, "日志规范发送方")

        status, data = client.send(AGENT_A, display, _content("调试"), "chat")
        assert status == 201, data

        assert _wait(lambda: _log_lines(data_dir, f"pushing to {agent_id}")), \
            f"开关打开后应有延迟队列流水行：{_log_lines(data_dir, 'pushing to')}"
        assert _wait(lambda: _log_lines(data_dir, f"queued to {agent_id}")), \
            f"开关打开后应有入队流水行：{_log_lines(data_dir, 'queued to')}"

        pushed = _log_lines(data_dir, f"pushing to {agent_id}")[0]
        queued = _log_lines(data_dir, f"queued to {agent_id}")[0]
        for line in (pushed, queued):
            assert line.startswith("[flute][debug] "), f"流水行前缀应为 [flute][debug]：{line}"

        # 降级的是日志，不是账：agent 离线 ⇒ 消息仍是 pending（投递语义未变）
        assert _delivery_status(data_dir, data["message_id"]) == "pending", \
            "关掉流水行不该影响投递语义（应仍为 pending，重连后送达）"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _boot_isolated(extra_env: dict):
    """起一个**隔离实例**（随机端口 ＋ 临时数据目录），返回 ``(proc, (client, data_dir))``。

    与共享夹具的区别只在 ``extra_env``（本文件用它开日志开关）。
    ⚠️ 日志**落盘**不接管道 —— 管道没人读会写满内核缓冲把服务端堵死。
    """
    data_dir = tempfile.mkdtemp(prefix="flute-logconv-")
    http_port, ws_port = _free_port(), _free_port()
    env = dict(os.environ)
    env["FLUTE_DATA_DIR"] = data_dir
    env["FLUTE_DELAY_SECONDS"] = "0"
    env["FLUTE_ECHO_WINDOW"] = "0"
    env.pop("PYTHONPATH", None)
    env.update(extra_env)

    server_log = open(os.path.join(data_dir, "server.log"), "w")
    proc = subprocess.Popen(
        [sys.executable, SERVER_PY, "--host", "127.0.0.1",
         "--port", str(http_port), "--ws-port", str(ws_port)],
        cwd=REPO_ROOT, env=env,
        stdout=server_log, stderr=subprocess.STDOUT, text=True,
    )
    server_log.close()

    client = FluteClient(f"http://127.0.0.1:{http_port}")
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"隔离实例提前退出（{proc.returncode}）")
        try:
            if client.get("/agents")[0] == 200:
                return proc, (client, data_dir)
        except Exception:
            time.sleep(0.2)
    proc.terminate()
    raise RuntimeError("隔离实例 20s 未就绪")


# ══════════════════════════════════════════════════════════════════════
#  4 · 写入侧原子性：无缓冲 stdout 下日志行不得被并发行拼断（回归）
# ══════════════════════════════════════════════════════════════════════

def test_log_lines_never_torn_under_unbuffered_stdout(admin_token):
    """回归：**无缓冲 stdout** 下 `print()` 会把一行拆成「正文」「换行」两笔
    `write()`；stdout 与 stderr 共用同一 fd（fixture 用 `stderr=STDOUT`）⇒
    并发的 stderr 日志行插进这两笔之间，server.log 里两行被拼成一行。

    触发条件 `PYTHONUNBUFFERED=1` 是 CI（GitHub Actions）与多数进程监管器的默认；
    未加修复时本用例在高并发下**稳定失败**（实测每轮数十处撕裂），
    修复（stdout 日志一律走 `_ws_out()` —— 正文＋换行一次 write）后零撕裂。
    """
    proc, (client, data_dir) = _boot_isolated({"PYTHONUNBUFFERED": "1"})
    try:
        n0 = next(_fresh)
        _register(client, admin_token, AGENT_A, f"原子性发送方{n0}")

        errors = []

        def churn(tid):
            try:
                for i in range(60):
                    aid, disp = f"torn:{tid}:{i}", f"撕裂对端{tid}-{i}"
                    st, data = client.register(aid, disp, "test", admin_token)
                    if st not in (201, 409):
                        errors.append((st, data))
                    st, data = client.send(AGENT_A, disp, _content("撕裂"), "chat")
                    if st != 201:
                        errors.append((st, data))
            except Exception as exc:  # pragma: no cover - 驱动异常即用例失败
                errors.append(repr(exc))

        threads = [threading.Thread(target=churn, args=(t,)) for t in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, f"驱动并发时出错：{errors[:3]}"

        lines = (Path(data_dir) / "server.log").read_text(errors="replace").splitlines()
        # 1) 防「空跑」：日志确实同时产生了 stdout 行与 stderr 行
        assert any("POST /api/v1/messages/to" in l for l in lines), \
            "没产生访问日志行，用例空跑"
        assert any("NO QUEUE for " in l for l in lines), "没产生失联告警行，用例空跑"
        # 2) 零撕裂：任一日志行里只允许出现一个行首标记
        torn = [l for l in lines if l.count("[flute]") >= 2]
        assert not torn, (
            "日志行被拼断（并发 stderr 行插进了 stdout 行的正文与换行之间）：\n"
            + "\n".join(torn[:5]))
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
