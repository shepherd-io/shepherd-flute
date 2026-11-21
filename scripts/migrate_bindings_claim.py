#!/usr/bin/env python3
"""绑定表 claim/scope 迁移 · `account_bindings` 升级到 `(channel, claim, external_id)`

把「一个渠道一个外部 id」的绑定表，升级成「一个渠道可以有多级标识」：

  1. `account_bindings` 加 `claim` / `scope`，主键重建为 `(channel, claim, external_id)`
  2. 老行的 `claim` 按 `external_id` 形状回填：
        `on_…` ⇒ `union_id`（tenant）  `ou_…` ⇒ `open_id`（app）  其余 ⇒ `username`（local）
     判不出的留空（空 claim 的行不会被在线解析命中 —— 需要人工确认后再绑）
  3. 建 `identity_unresolved`（认不出的入站审计表）

用法：

    python scripts/migrate_bindings_claim.py --db /tmp/flute-copy.db --check   # 只读报告
    python scripts/migrate_bindings_claim.py --db /tmp/flute-copy.db --apply   # 事务内执行

🔴 `--check` 一个字节都不写（连接上 `PRAGMA query_only=ON`）；`--apply` 用
   `BEGIN IMMEDIATE` 包住整段重建，中途失败一律回滚 —— 不会留下「半张表」。

🔴 幂等：已升级的库上 `--check` 报「已升级」，`--apply` 两项变更计数都是 0。

不依赖第三方包（与服务端其余部分一致）。
"""

import argparse
import json
import os
import sqlite3
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import unified_model as um  # noqa: E402

TARGET_PK = ["channel", "claim", "external_id"]


def _default_db():
    data_dir = os.environ.get("FLUTE_DATA_DIR") or os.path.expanduser(
        "~/.shepherd-flute/data")
    return os.path.join(data_dir, "flute.db")


def _pk_columns(conn, table):
    try:
        rows = conn.execute(f"PRAGMA table_info('{table}')").fetchall()
    except sqlite3.Error:
        return []
    keyed = [r for r in rows if int(r[5] or 0) > 0]
    return [r[1] for r in sorted(keyed, key=lambda r: int(r[5]))]


def _columns(conn, table):
    try:
        return [r[1] for r in conn.execute(f"PRAGMA table_info('{table}')").fetchall()]
    except sqlite3.Error:
        return []


def inspect(db_path):
    """只读盘点：将回填多少条 / 多少条无法判定（不改库）。"""
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA query_only = ON")       # 只读闸：这条连接写不进任何东西
        table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table'"
            " AND name = 'account_bindings'").fetchone() is not None
        cols = _columns(conn, "account_bindings") if table else []
        pk = _pk_columns(conn, "account_bindings") if table else []
        upgraded = ("claim" in cols and "scope" in cols and pk == TARGET_PK)
        claim_col = "claim" if "claim" in cols else "'' AS claim"
        rows = (conn.execute(
            f"SELECT channel, external_id, {claim_col} FROM account_bindings")
            .fetchall() if table else [])
        will_backfill, undecidable, already = 0, 0, 0
        for row in rows:
            current = (row["claim"] or "").strip()
            if current:
                already += 1
            elif um.infer_claim(row["external_id"]):
                will_backfill += 1
            else:
                undecidable += 1
        unresolved = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table'"
            " AND name = 'identity_unresolved'").fetchone() is not None
        return {
            "db": db_path,
            "table_exists": table,
            "upgraded": upgraded,
            "columns": cols,
            "primary_key": pk,
            "bindings": len(rows),
            "will_backfill": will_backfill,
            "already_claimed": already,
            "undecidable": undecidable,
            "unresolved_table": unresolved,
        }
    finally:
        conn.close()


def apply(db_path):
    """事务内执行升级；返回变更报告（幂等：第二次全 0）。"""
    conn = sqlite3.connect(db_path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            report = um.migrate_bindings_claim(conn)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return report
    finally:
        conn.close()


def _print_report(info, title="绑定表现状"):
    print(f"── {title} ────────────────────────────────────────")
    print(f"  库文件              {info['db']}")
    if not info["table_exists"]:
        print("  绑定表              不存在（这个库还没有外部身份绑定）")
        print("──────────────────────────────────────────────────────")
        return
    print(f"  主键                ({', '.join(info['primary_key'])})")
    print(f"  已升级              {'是' if info['upgraded'] else '否'}")
    print(f"  绑定行数            {info['bindings']}")
    print(f"  将回填              {info['will_backfill']} 条"
          "（按 external_id 形状判定 claim）")
    print(f"  无法判定            {info['undecidable']} 条（claim 留空，需人工确认）")
    print(f"  已有 claim          {info['already_claimed']} 条")
    print(f"  审计表              {'已存在' if info['unresolved_table'] else '未建'}")
    print("──────────────────────────────────────────────────────")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="绑定表升级：account_bindings 加 claim/scope、重建主键、"
                    "建 identity_unresolved")
    parser.add_argument("--db", default=None, help="库文件路径（默认 ~/.shepherd-flute/data/flute.db）")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="只读报告，不改库（默认）")
    mode.add_argument("--apply", action="store_true", help="事务内执行升级")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出（脚本用）")
    args = parser.parse_args(argv)

    db_path = os.path.abspath(os.path.expanduser(args.db or _default_db()))
    if not os.path.exists(db_path):
        print(f"✗ 库文件不存在：{db_path}", file=sys.stderr)
        print("  先启动一次牧笛让它自己建库，或用 --db 指到副本。", file=sys.stderr)
        return 2

    before = inspect(db_path)

    if not args.apply:
        if args.json:
            print(json.dumps(before, ensure_ascii=False, indent=2))
        else:
            _print_report(before)
            if before["table_exists"] and not before["upgraded"]:
                print(f"→ 演练：{before['will_backfill']} 条将回填 claim，"
                      f"{before['undecidable']} 条无法判定；"
                      "确认后加 --apply 执行")
        return 0

    try:
        report = apply(db_path)
    except sqlite3.Error as exc:
        print(f"✗ 升级失败（已回滚）：{exc}", file=sys.stderr)
        return 1

    after = inspect(db_path)
    payload = {
        "db": db_path,
        "applied": True,
        "bindings_rekeyed": report.get("bindings_rekeyed", 0),
        "unresolved_created": report.get("unresolved_created", 0),
        "will_backfill_before": before["will_backfill"],
        "undecidable_before": before["undecidable"],
        "after": after,
    }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    _print_report(after, title="升级后")
    print(f"本次：回填 {payload['bindings_rekeyed']} 条绑定"
          f"（其中按形状判定 {payload['will_backfill_before']} 条，"
          f"无法判定 {payload['undecidable_before']} 条）；"
          f"审计表{'已新建' if payload['unresolved_created'] else '已存在'}")
    if not after["upgraded"]:
        print("✗ 升级后主键形状仍不对 —— 请检查库文件", file=sys.stderr)
        return 1
    print("✓ 升级完成（可重复执行，结果不变）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
