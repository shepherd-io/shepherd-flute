#!/usr/bin/env python3
"""统一通信模型迁移 · Unified messaging model migration（P0，幂等）

把存量「agent 专用 + channel 键」的库，长成「账号 + 一对一 会话 + 会话内 seq」：

  1. `accounts`        ← `agent_accounts`（kind='agent'）
  2. `credentials`     ← `agent_keys`（cred_type='agent_key'，只搬哈希）
  3. `conversations`   ← 现有 `dm:` 频道拆成参与者对（cv_ + ULID，排序后 UNIQUE）
  4. `flute_messages`  ＋ `unified_conv_id` / `seq`
        · 会话内按 `id` 升序赋 1..N（**只看 seq IS NULL 的行**，已分配的永不重算）
        · 解不出参与者对的老消息（频道广播 / 极老的空会话）归 `cv_legacy`
  5. `device_cursors`  （P2 多设备游标，本期建表 + 单调写入口）

🔴 **幂等**：判据全在 `unified_model.ensure_unified_schema()` 里（列缺才加、行缺才插、
   seq 空才回填、last_seq 只升不降）。连跑两次，第二次的变更计数必须逐项为 0。

🔴 **只做加法**：旧列 `flute_messages.conversation_id`（A2A 状态机会话键）一个字不动，
   旧接口行为不变 —— 这也是本脚本不做「写回旧列」的原因。

用法：
    python scripts/migrate_unified_model.py                  # 默认库
    python scripts/migrate_unified_model.py --db /tmp/x.db   # 指定库（演练副本）
    python scripts/migrate_unified_model.py --check          # 只报告现状，不写库
    python scripts/migrate_unified_model.py --json           # 机器可读快照

不依赖第三方包（服务端其余部分同样只用标准库）。
"""

import argparse
import contextlib
import json
import os
import sqlite3
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

#: 变更判据用到的计数键（before/after 差值）
DELTA_KEYS = ("accounts", "credentials", "conversations", "messages_with_seq")


def _resolve_db_path(arg):
    if arg:
        return os.path.abspath(os.path.expanduser(arg))
    data_dir = os.environ.get("FLUTE_DATA_DIR") or os.path.expanduser("~/.shepherd-flute/data")
    return os.path.join(data_dir, "flute.db")


def _columns(conn, table):
    try:
        return {r[1] for r in conn.execute(f"PRAGMA table_info('{table}')").fetchall()}
    except sqlite3.Error:
        return set()


def _count(conn, sql, params=()):
    try:
        return int(conn.execute(sql, params).fetchone()[0])
    except sqlite3.Error:
        return -1  # 表 / 列还不存在


def _snapshot(db_path):
    """统一模型的可核对快照（迁移前后 / 两次运行之间比它）。"""
    conn = sqlite3.connect(db_path)
    msg_cols = _columns(conn, "flute_messages")
    has_seq = "seq" in msg_cols
    try:
        journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0] or ""
    except sqlite3.Error:
        journal_mode = ""
    snap = {
        "db": db_path,
        "journal_mode": journal_mode,
        "agents": _count(conn, "SELECT COUNT(*) FROM flute_agents"),
        "accounts": _count(conn, "SELECT COUNT(*) FROM accounts"),
        "accounts_agent_kind": _count(
            conn, "SELECT COUNT(*) FROM accounts WHERE kind = 'agent'"),
        "credentials": _count(conn, "SELECT COUNT(*) FROM credentials"),
        "credentials_active": _count(
            conn, "SELECT COUNT(*) FROM credentials WHERE COALESCE(revoked_at, '') = ''"),
        "conversations": _count(conn, "SELECT COUNT(*) FROM conversations"),
        "device_cursors": _count(conn, "SELECT COUNT(*) FROM device_cursors"),
        "messages": _count(conn, "SELECT COUNT(*) FROM flute_messages"),
        "messages_with_seq": _count(
            conn, "SELECT COUNT(*) FROM flute_messages WHERE seq IS NOT NULL") if has_seq else 0,
        "messages_without_seq": _count(
            conn, "SELECT COUNT(*) FROM flute_messages WHERE seq IS NULL") if has_seq else -1,
        "legacy_messages": _count(
            conn, "SELECT COUNT(*) FROM flute_messages WHERE unified_conv_id = 'cv_legacy'")
        if "unified_conv_id" in msg_cols else -1,
        "last_seq_sum": _count(conn, "SELECT COALESCE(SUM(last_seq), 0) FROM conversations"),
        "dup_conv_seq": _count(
            conn, "SELECT COUNT(*) FROM (SELECT unified_conv_id, seq, COUNT(*) c"
                  " FROM flute_messages WHERE seq IS NOT NULL"
                  " GROUP BY unified_conv_id, seq HAVING c > 1)") if has_seq else -1,
    }
    conn.close()
    return snap


def _print_snapshot(snap):
    print("── 统一模型现状 ─────────────────────────────────────────")
    print(f"  库文件                      {snap['db']}")
    print(f"  journal_mode                {snap['journal_mode']}")
    print(f"  存量目录 agent              {snap['agents']}")
    print(f"  accounts（kind='agent'）    {snap['accounts_agent_kind']}"
          f" / 全部 {snap['accounts']}")
    print(f"  credentials（未吊销）        {snap['credentials_active']}"
          f" / 全部 {snap['credentials']}")
    print(f"  conversations               {snap['conversations']}"
          f"（last_seq 合计 {snap['last_seq_sum']}）")
    print(f"  device_cursors              {snap['device_cursors']}")
    print(f"  消息总数                     {snap['messages']}"
          f"（已分配 seq {max(snap['messages_with_seq'], 0)}"
          f"，未分配 {max(snap['messages_without_seq'], 0)}）")
    print(f"  归入 cv_legacy 的消息        {max(snap['legacy_messages'], 0)}")
    print(f"  (会话, seq) 重复组           {max(snap['dup_conv_seq'], 0)}")
    print("──────────────────────────────────────────────────────")


def _delta(before, after):
    out = {}
    for key in DELTA_KEYS:
        if after[key] < 0:
            continue
        out[key] = after[key] if before[key] < 0 else after[key] - before[key]
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="牧笛统一通信模型迁移（幂等）：accounts / credentials / conversations"
                    " / messages.seq / device_cursors")
    parser.add_argument("--db", default=None, help="库文件路径（默认 ~/.shepherd-flute/data/flute.db）")
    parser.add_argument("--check", action="store_true", help="只报告现状，不改库")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出快照（脚本用）")
    args = parser.parse_args(argv)

    db_path = _resolve_db_path(args.db)
    if not os.path.exists(db_path):
        print(f"✗ 库文件不存在：{db_path}", file=sys.stderr)
        print("  先启动一次牧笛（python server.py）让它自己建库，或用 --db 指到副本。",
              file=sys.stderr)
        return 2

    os.environ["FLUTE_DATA_DIR"] = os.path.dirname(db_path)

    if args.check:
        snap = _snapshot(db_path)
        if args.json:
            print(json.dumps(snap, ensure_ascii=False, indent=2))
        else:
            _print_snapshot(snap)
        return 0

    before = _snapshot(db_path)

    import db as db_module          # 延迟导入：先设好 FLUTE_DATA_DIR（db 在 import 时算路径）
    # --db 指到非默认文件名时，db 的模块级路径要跟着改（否则它会去写旁边的 flute.db）
    db_module.DB_PATH = db_path
    db_module.DB_DIR = os.path.dirname(db_path)
    # ensure_schema 会打迁移进度行（`[flute] migrate: …`）：进 stderr，
    # stdout 留给 --json / 报告，别把机器可读输出弄脏。
    with contextlib.redirect_stdout(sys.stderr):
        db_module.ensure_schema()

    after = _snapshot(db_path)
    delta = _delta(before, after)

    if args.json:
        print(json.dumps({"before": before, "after": after, "delta": delta},
                         ensure_ascii=False, indent=2))
        return 0

    _print_snapshot(after)
    print("本次变更：", ("无（库已是最新，幂等）" if not any(delta.values())
                        else ", ".join(f"{k} +{v}" for k, v in delta.items() if v)))
    if after["messages_without_seq"] > 0:
        print(f"⚠️ 仍有 {after['messages_without_seq']} 条消息没有 seq —— "
              "再跑一次即可补齐（或检查 flute_messages 是否有异常行）")
        return 1
    if after["dup_conv_seq"] > 0:
        print(f"✗ 发现 {after['dup_conv_seq']} 组 (会话, seq) 重复 —— 不得切换", file=sys.stderr)
        return 1
    if after["journal_mode"].lower() != "wal":
        print(f"⚠️ journal_mode = {after['journal_mode']}（期望 wal）", file=sys.stderr)
    print("✓ 迁移完成（可重复执行，结果不变）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
