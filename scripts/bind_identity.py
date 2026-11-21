#!/usr/bin/env python3
"""外部身份 ↔ 牧笛账号 的运维命令（绑定 / 解绑 / 查询）。

用途只有一个：**说清楚「这个人是谁」**。牧笛之前，飞书里的人是 `ou_xxx` / `on_xxx`、
Web 里的人是用户名；接入牧笛之后，这个人是 16 位 uid。绑定表就是这两者的对照表。

    # 给一个飞书用户建人格（只建账号，不搬消息）
    python scripts/bind_identity.py create-human --handle zhangsan --display 张三

    # 把他的飞书身份绑到这个人格（claim 不传时按 external_id 形状推断）
    python scripts/bind_identity.py bind --channel feishu --external ou_xxx --uid <UID> \
        [--claim open_id] [--scope app]

    # 查这个人是谁 / 这个号是谁
    python scripts/bind_identity.py resolve --channel feishu --external ou_xxx [--claim open_id]
    python scripts/bind_identity.py list --uid <UID> [--channel feishu] [--claim open_id]

    # 解绑（软删，历史保留）
    python scripts/bind_identity.py unbind --channel feishu --external ou_xxx [--claim open_id]

    # 认不出的入站（该给谁补绑定的待办清单）
    python scripts/bind_identity.py unresolved

所有命令输出 JSON（`--json` 为默认），便于脚本消费。
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import accounts              # noqa: E402
import identity_bindings as ib  # noqa: E402
import unified_model as um   # noqa: E402


def _conn(path: str | None) -> sqlite3.Connection:
    path = path or os.environ.get("SHEPHERD_FLUTE_DB") or _default_db()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    um.ensure_unified_schema(conn)
    return conn


def _default_db() -> str:
    import db as db_module

    return db_module.DB_PATH


def _print(obj) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2,
                     default=lambda o: dict(o) if isinstance(o, sqlite3.Row) else str(o)))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="牧笛外部身份绑定")
    parser.add_argument("--db", default="", help="库路径（默认取 SHEPHERD_FLUTE_DB / 标准位置）")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_h = sub.add_parser("create-human", help="建一个人类账号（kind='human'）")
    p_h.add_argument("--handle", required=True)
    p_h.add_argument("--display", required=True)
    p_h.add_argument("--owner", default="", help="归属账号 uid（可选，不参与鉴权）")

    p_b = sub.add_parser("bind", help="绑定外部身份到账号")
    p_b.add_argument("--channel", required=True)
    p_b.add_argument("--external", required=True)
    p_b.add_argument("--uid", required=True)
    p_b.add_argument("--claim", default="",
                     help="标识类型（union_id / open_id / username …；不传按形状推断）")
    p_b.add_argument("--scope", default="",
                     help="稳定范围（global / tenant / app / local；不传按 claim 推）")
    p_b.add_argument("--label", default="")
    p_b.add_argument("--allow-move", action="store_true",
                     help="允许把已绑定到别人的身份改绑过来")

    p_r = sub.add_parser("resolve", help="查外部身份对应的账号")
    p_r.add_argument("--channel", required=True)
    p_r.add_argument("--external", required=True)
    p_r.add_argument("--claim", default="", help="标识类型（不传则先按形状推断再全 claim 兜底）")

    p_l = sub.add_parser("list", help="列绑定")
    p_l.add_argument("--channel", default="")
    p_l.add_argument("--claim", default="")
    p_l.add_argument("--uid", default="")
    p_l.add_argument("--include-revoked", action="store_true")

    p_u = sub.add_parser("unbind", help="解绑（软删）")
    p_u.add_argument("--channel", required=True)
    p_u.add_argument("--external", required=True)
    p_u.add_argument("--claim", default="", help="标识类型（不传则解绑该 external_id 的全部活行）")

    p_n = sub.add_parser("unresolved", help="列认不出的入站（待补绑定）")
    p_n.add_argument("--limit", type=int, default=100)

    args = parser.parse_args(argv)
    conn = _conn(args.db or None)
    try:
        if args.cmd == "create-human":
            account = accounts.create_human_account(
                handle=args.handle, display_name=args.display,
                owner_uid=args.owner, conn=conn)
            conn.commit()
            _print({"ok": True, "account": account})
        elif args.cmd == "bind":
            got = ib.bind(conn, args.channel, args.external, args.uid,
                          claim=args.claim, scope=args.scope,
                          label=args.label, created_by="cli",
                          allow_move=args.allow_move)
            conn.commit()
            _print({"ok": True, "binding": got})
        elif args.cmd == "resolve":
            _print({"ok": True,
                    "account": ib.resolve(conn, args.channel, args.external,
                                          claim=args.claim)})
        elif args.cmd == "list":
            uid = args.uid.strip().upper()
            rows = (ib.for_uid(conn, uid) if uid
                    else ib.list_bindings(conn, channel=args.channel,
                                          claim=args.claim,
                                          include_revoked=args.include_revoked))
            _print({"ok": True, "count": len(rows), "bindings": rows})
        elif args.cmd == "unbind":
            _print({"ok": True, "unbound": ib.unbind(conn, args.channel,
                                                     args.external,
                                                     claim=args.claim)})
            conn.commit()
        elif args.cmd == "unresolved":
            rows = ib.list_unresolved(conn, limit=args.limit)
            _print({"ok": True, "count": len(rows), "unresolved": rows})
    except ib.BindingError as exc:
        _print({"ok": False, "code": exc.code, "error": str(exc)})
        return 1
    except ValueError as exc:
        _print({"ok": False, "code": "invalid", "error": str(exc)})
        return 1
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
