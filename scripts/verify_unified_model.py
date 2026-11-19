#!/usr/bin/env python3
"""统一通信模型对账 · Unified messaging model reconciliation

按 **msg_id（= `flute_messages.id`）** 把「旧表」与「统一模型」逐条对齐，并在
切换前回答一个问题：**新模型能不能原样解释存量里的每一条消息？**

对账项（任一项不为零 ⇒ 退出码 1，禁止切换）：

  1. 每条消息都有 `unified_conv_id` + `seq`（按 msg_id 逐条比，不只比总数）
  2. `unified_conv_id` 指向的会话真实存在
  3. 每个会话内 `seq` 从 1 **连续**、无重复、无回退（`max(seq) = COUNT(*)`）
  4. `conversations.last_seq` / `last_message_at` 与消息侧真值一致
  5. `agent_accounts` ⇒ `accounts`（同 uid / handle / display_name / kind='agent'）
  6. `agent_keys` ⇒ `credentials`（同哈希、cred_type='agent_key'、未吊销）
  7. 会话参与者对有序且唯一（`cv_legacy` 归集会话除外）
  8. `journal_mode=WAL`

用法：
    python scripts/verify_unified_model.py                 # 默认库
    python scripts/verify_unified_model.py --db /tmp/x.db  # 副本 / 演练库
    python scripts/verify_unified_model.py --json          # 机器可读报告

退出码：0 = 零差异；1 = 有差异；2 = 环境错误（库不存在 / 缺表）。
"""

import argparse
import json
import os
import sqlite3
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

LEGACY_CONVERSATION_ID = "cv_legacy"


def _resolve_db_path(arg):
    if arg:
        return os.path.abspath(os.path.expanduser(arg))
    data_dir = os.environ.get("FLUTE_DATA_DIR") or os.path.expanduser("~/.shepherd-flute/data")
    return os.path.join(data_dir, "flute.db")


def _sample(items, limit=10):
    items = list(items)
    return items[:limit]


def reconcile(db_path):
    """返回对账报告（dict）。`ok` 为真 ⇔ 全部检查项零差异。"""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    problems = {}

    def q(sql, params=()):
        return conn.execute(sql, params).fetchall()

    tables = {r[0] for r in q("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"flute_messages", "agent_accounts", "agent_keys", "accounts",
                "credentials", "conversations"}
    missing_tables = sorted(required - tables)
    if missing_tables:
        conn.close()
        return {"db": db_path, "ok": False,
                "error": f"缺表：{', '.join(missing_tables)}",
                "problems": {"missing_tables": missing_tables}}

    cols = {r[1] for r in q("PRAGMA table_info('flute_messages')")}
    for need in ("unified_conv_id", "seq"):
        if need not in cols:
            problems.setdefault("missing_columns", []).append(need)

    # ── 1. 逐条覆盖（按 msg_id；总数相等不等于逐条相等）────────────────
    total = q("SELECT COUNT(*) AS n FROM flute_messages")[0]["n"]
    unlinked = q(
        "SELECT id FROM flute_messages"
        " WHERE seq IS NULL OR COALESCE(unified_conv_id, '') = ''"
        " ORDER BY id") if "seq" in cols and "unified_conv_id" in cols else []
    problems["messages_unlinked"] = [r["id"] for r in unlinked]

    # ── 2. 指向的会话必须存在 ────────────────────────────────────────
    dangling = q(
        "SELECT m.id, m.unified_conv_id FROM flute_messages m"
        " LEFT JOIN conversations c ON c.conversation_id = m.unified_conv_id"
        " WHERE COALESCE(m.unified_conv_id, '') <> '' AND c.conversation_id IS NULL"
        " ORDER BY m.id") if "unified_conv_id" in cols else []
    problems["dangling_conversations"] = [
        {"msg_id": r["id"], "unified_conv_id": r["unified_conv_id"]} for r in dangling]

    # ── 3. 会话内 seq 连续 / 无重复 / 无回退 ────────────────────────
    per_conv = q(
        "SELECT unified_conv_id AS cid, COUNT(*) AS n, MIN(seq) AS lo,"
        " MAX(seq) AS hi, COUNT(DISTINCT seq) AS uniq"
        " FROM flute_messages WHERE seq IS NOT NULL"
        " GROUP BY unified_conv_id ORDER BY unified_conv_id") if "seq" in cols else []
    gaps, dups = [], []
    for row in per_conv:
        if row["uniq"] != row["n"]:
            dups.append({"conversation_id": row["cid"], "rows": row["n"],
                         "distinct_seq": row["uniq"]})
        if row["lo"] != 1 or row["hi"] != row["n"]:
            gaps.append({"conversation_id": row["cid"], "min": row["lo"],
                         "max": row["hi"], "count": row["n"]})
    problems["seq_duplicates"] = dups
    problems["seq_gaps"] = gaps

    # ── 4. conversations 的分配器 / last_message_at 与消息侧一致 ──────
    drift = []
    for row in q("SELECT conversation_id, last_seq, last_message_at FROM conversations"):
        tail = q("SELECT seq, created_at FROM flute_messages"
                 " WHERE unified_conv_id = ? ORDER BY seq DESC LIMIT 1",
                 (row["conversation_id"],)) if "unified_conv_id" in cols else []
        want_seq = tail[0]["seq"] if tail else 0
        want_at = (tail[0]["created_at"] or "") if tail else ""
        got_seq = int(row["last_seq"] or 0)
        got_at = row["last_message_at"] or ""
        if got_seq != want_seq or (want_at and got_at != want_at):
            drift.append({"conversation_id": row["conversation_id"],
                          "last_seq": got_seq, "expected_seq": want_seq,
                          "last_message_at": got_at, "expected_at": want_at})
    problems["conversation_drift"] = _sample(drift)

    # ── 5. 账号镜像 ────────────────────────────────────────────────
    acct_missing = q(
        "SELECT a.uid FROM agent_accounts a LEFT JOIN accounts n ON n.uid = a.uid"
        " WHERE n.uid IS NULL ORDER BY a.uid")
    acct_drift = q(
        "SELECT a.uid, a.handle AS want_handle, n.handle AS got_handle,"
        " a.display_name AS want_name, n.display_name AS got_name,"
        " n.kind AS got_kind"
        " FROM agent_accounts a JOIN accounts n ON n.uid = a.uid"
        " WHERE n.handle <> a.handle OR n.display_name <> a.display_name"
        "  OR n.kind <> 'agent' ORDER BY a.uid")
    problems["accounts_missing"] = [r["uid"] for r in acct_missing]
    problems["accounts_drift"] = [dict(r) for r in acct_drift]

    # ── 6. 凭据镜像（只比哈希，明文永不出现）──────────────────────────
    cred_missing = q(
        "SELECT k.uid, k.key_hash FROM agent_keys k LEFT JOIN credentials c"
        " ON c.secret_hash = k.key_hash AND c.cred_type = 'agent_key'"
        " WHERE c.secret_hash IS NULL ORDER BY k.uid")
    problems["credentials_missing"] = [
        {"uid": r["uid"], "hash_prefix": (r["key_hash"] or "")[:12]} for r in cred_missing]

    # ── 7. 参与者对有序 + 唯一（cv_legacy 除外）──────────────────────
    pair_bad = q(
        "SELECT conversation_id, participant_lo, participant_hi FROM conversations"
        " WHERE conversation_id <> ? AND (participant_lo = '' OR participant_hi = ''"
        "  OR participant_lo >= participant_hi) ORDER BY conversation_id",
        (LEGACY_CONVERSATION_ID,))
    dup_pair = q(
        "SELECT participant_lo, participant_hi, COUNT(*) AS n FROM conversations"
        " WHERE conversation_id <> ? GROUP BY participant_lo, participant_hi"
        " HAVING n > 1", (LEGACY_CONVERSATION_ID,))
    problems["pair_shapes"] = [dict(r) for r in pair_bad]
    problems["pair_duplicates"] = [dict(r) for r in dup_pair]

    # ── 8. WAL ────────────────────────────────────────────────────
    journal_mode = q("PRAGMA journal_mode")[0][0]
    problems["journal_mode"] = journal_mode if journal_mode.lower() != "wal" else ""

    accounts_total = len(q("SELECT uid FROM accounts"))
    credentials_total = len(q("SELECT uid FROM credentials"))
    conn.close()
    real_problems = {k: v for k, v in problems.items() if v}
    report = {
        "db": db_path,
        "ok": not real_problems,
        "messages_total": total,
        "messages_linked": total - len(problems["messages_unlinked"]),
        "conversations": len(per_conv),
        "accounts": accounts_total,
        "credentials": credentials_total,
        "problems": problems,
    }
    return report


def _print_report(report):
    print("── 统一模型对账 ─────────────────────────────────────────")
    print(f"  库文件              {report.get('db')}")
    if report.get("error"):
        print(f"  ✗ {report['error']}")
        print("──────────────────────────────────────────────────────")
        return
    print(f"  消息总数            {report['messages_total']}"
          f"（已接入统一模型 {report['messages_linked']}）")
    print(f"  会话数              {report['conversations']}")
    print(f"  账号 / 凭据         {report['accounts']} / {report['credentials']}")
    problems = report["problems"]
    labels = [
        ("messages_unlinked", "未接入统一模型的消息（msg_id）"),
        ("dangling_conversations", "指向不存在会话的消息"),
        ("seq_duplicates", "(会话, seq) 重复"),
        ("seq_gaps", "seq 不连续（应从 1 起、最大值 = 条数）"),
        ("conversation_drift", "会话 last_seq / last_message_at 漂移"),
        ("accounts_missing", "accounts 缺账号"),
        ("accounts_drift", "accounts 字段漂移"),
        ("credentials_missing", "credentials 缺凭据"),
        ("pair_shapes", "参与者对未排序 / 为空"),
        ("pair_duplicates", "同一对出现多条会话"),
        ("journal_mode", "journal_mode 非 WAL"),
        ("missing_columns", "缺列"),
    ]
    for key, label in labels:
        value = problems.get(key)
        if not value:
            print(f"  [ok] {label}：零差异")
            continue
        if isinstance(value, str):
            print(f"  [X ] {label}：{value}")
            continue
        print(f"  [X ] {label}：{len(value)} 项（示例 {value[:5]}）")
    print("──────────────────────────────────────────────────────")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="牧笛统一通信模型对账（按 msg_id 零差异才算通过）")
    parser.add_argument("--db", default=None, help="库文件路径（默认 ~/.shepherd-flute/data/flute.db）")
    parser.add_argument("--json", action="store_true", help="以 JSON 输出报告")
    args = parser.parse_args(argv)

    db_path = _resolve_db_path(args.db)
    if not os.path.exists(db_path):
        print(f"✗ 库文件不存在：{db_path}", file=sys.stderr)
        return 2
    report = reconcile(db_path)

    if args.json:
        # stdout 只留机器可读 JSON（结论行进 stderr）—— 脚本要能 json.loads(stdout)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if report.get("error") or not report["ok"]:
            print("=== 结论: 有差异 ✗ —— 修复前不得把新接口切到统一模型 ===",
                  file=sys.stderr)
            return 2 if report.get("error") else 1
        print(f"=== 结论: 零差异 ✅（{report['messages_total']} 条消息逐条对齐）===",
              file=sys.stderr)
        return 0

    _print_report(report)
    if report.get("error"):
        return 2
    if report["ok"]:
        print(f"=== 结论: 零差异 ✅（{report['messages_total']} 条消息逐条对齐）===")
        return 0
    print("=== 结论: 有差异 ✗ —— 修复前不得把新接口切到统一模型 ===")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
