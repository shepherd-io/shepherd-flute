#!/usr/bin/env python3
"""牧笛身份迁移 · Flute identity migration（v5.0，幂等）

把「`agent_id` 字符串主键」迁到「16 位 uid 主键」的**服务端一半**：
  1. 建身份四表（`agent_accounts` / `agent_keys` / `agent_relations` / `agent_aliases`）
  2. `flute_agents.display_name` 去掉 UNIQUE（允许两台机器同名）—— 重建表
  3. `flute_messages` 增 `sender_uid` / `target_uid`（旧列保留，历史消息不改写）
  4. 存量 `agent_id` 全量写入 `agent_aliases`（`agent_id ⇒ uid`）

🔴 **幂等**：判据全在 `db.ensure_schema()` 里（缺列才加、有 UNIQUE 才重建、已登记才跳过）。
   连跑两次，第二次的报告必须逐项为 0 —— 这也是验收项。

用法：
    python scripts/migrate_identity.py                     # 用默认库（~/.shepherd-flute/data/flute.db）
    python scripts/migrate_identity.py --db /tmp/x.db      # 指定库（测试 / 演练副本）
    python scripts/migrate_identity.py --check             # 只报告现状，不写库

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


def _resolve_db_path(arg: str | None) -> str:
    if arg:
        return os.path.abspath(os.path.expanduser(arg))
    data_dir = os.environ.get("FLUTE_DATA_DIR") or os.path.expanduser("~/.shepherd-flute/data")
    return os.path.join(data_dir, "flute.db")


def _snapshot(db_path: str) -> dict:
    """身份层的可核对快照（迁移前后 / 两次运行之间比它）。"""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    def count(sql: str, params=()) -> int:
        try:
            return int(conn.execute(sql, params).fetchone()[0])
        except sqlite3.Error:
            return -1  # 表还不存在

    def columns(table: str) -> list:
        try:
            return [r[1] for r in conn.execute(f"PRAGMA table_info('{table}')").fetchall()]
        except sqlite3.Error:
            return []

    def unique_columns(table: str) -> list:
        out = []
        for idx in conn.execute(f"PRAGMA index_list('{table}')").fetchall():
            if idx[2]:
                out.append([r[2] for r in conn.execute(f"PRAGMA index_info('{idx[1]}')")])
        return out

    snapshot = {
        "db": db_path,
        "agents": count("SELECT COUNT(*) FROM flute_agents"),
        "accounts": count("SELECT COUNT(*) FROM agent_accounts"),
        "keys": count("SELECT COUNT(*) FROM agent_keys"),
        "relations": count("SELECT COUNT(*) FROM agent_relations"),
        "aliases": count("SELECT COUNT(*) FROM agent_aliases"),
        "messages": count("SELECT COUNT(*) FROM flute_messages"),
        "messages_with_sender_uid": count(
            "SELECT COUNT(*) FROM flute_messages WHERE COALESCE(sender_uid,'') <> ''")
        if "sender_uid" in columns("flute_messages") else -1,
        "flute_agents_unique": unique_columns("flute_agents"),
        "flute_messages_columns": columns("flute_messages"),
        "unmapped_agents": count(
            "SELECT COUNT(*) FROM flute_agents f WHERE NOT EXISTS ("
            "  SELECT 1 FROM agent_aliases l WHERE l.alias = f.agent_id)"
            " AND NOT EXISTS (SELECT 1 FROM agent_accounts a WHERE a.uid = f.agent_id)"),
    }
    conn.close()
    return snapshot


def _print_snapshot(snap: dict) -> None:
    print("── 身份层现状 ─────────────────────────────────────────")
    print(f"  库文件            {snap['db']}")
    print(f"  存量目录 agent    {snap['agents']}")
    print(f"  账号 agent_accounts {snap['accounts']}")
    print(f"  凭据 agent_keys   {snap['keys']}（只存哈希）")
    print(f"  关系 agent_relations {snap['relations']}")
    print(f"  别名 agent_aliases {snap['aliases']}")
    print(f"  消息总数          {snap['messages']}"
          f"（带 sender_uid 的 {max(snap['messages_with_sender_uid'], 0)} 条 —— 历史消息不回填）")
    print(f"  未映射到 uid 的 agent {snap['unmapped_agents']}")
    uniq = [c for c in snap["flute_agents_unique"] if c == ["display_name"]]
    print(f"  flute_agents.display_name UNIQUE {'仍在（需要重建）' if uniq else '已移除（允许重名）'}")
    cols = snap["flute_messages_columns"]
    have = [c for c in ("sender_uid", "target_uid") if c in cols]
    print(f"  flute_messages uid 列 {', '.join(have) if have else '缺失'}")
    print("──────────────────────────────────────────────────────")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="牧笛身份迁移（幂等）：agent_id ⇒ 16 位 uid + 别名 + 凭据哈希表")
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
    # 表之前不存在时（before = -1）差值没有意义 ⇒ 直接报「建成后的行数」
    delta = {}
    for key in ("accounts", "keys", "relations", "aliases"):
        if after[key] < 0:
            continue
        delta[key] = after[key] if before[key] < 0 else after[key] - before[key]

    if args.json:
        print(json.dumps({"before": before, "after": after, "delta": delta},
                         ensure_ascii=False, indent=2))
        return 0

    _print_snapshot(after)
    print("本次变更：", ("无（库已是最新，幂等）" if not any(delta.values())
                        else ", ".join(f"{k} +{v}" for k, v in delta.items() if v)))
    if after["unmapped_agents"]:
        print(f"⚠️ 仍有 {after['unmapped_agents']} 个 agent 没有 uid 映射 —— "
              "再跑一次本脚本即可补齐（或检查 flute_agents 是否有异常行）")
        return 1
    print("✓ 迁移完成（可重复执行，结果不变）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
