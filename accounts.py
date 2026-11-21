#!/usr/bin/env python3
"""账号目录 · Agent account directory（身份表**唯一**的 SQL 出口）

真源：shepherd-flow/docs/design/account-identity.md §三 / §五

四张表，各司其职：

    agent_accounts(uid PK, handle UNIQUE, display_name, framework, status)
          ├── agent_keys(uid, key_hash)                     # 凭据：只存哈希
          └── agent_relations(parent_uid, child_uid, relation)  # 归属：不是权限
    agent_aliases(alias PK, uid)                            # 历史 id / 旧 handle

三条纪律（照真源抄，别在这里加「聪明」的东西）：
  1. **寻址只认 uid 与 handle**（`display_name` 允许重名，重名时拒发并提示改用 uid/handle）
  2. **关系不参与鉴权** —— `agent_relations` 只表达归属，任何鉴权路径都不许读它
  3. **凭据只落哈希** —— 明文只在注册/轮换的响应里出现一次

为什么关系表不进鉴权：一旦读它做授权，「归属」和「授权」就重新耦合，
删一条主子关系会连带改变可达性 —— 那正是这次要拆开的东西。
"""

import re
import sqlite3

import identity
import unified_model

#: 关系取值目前只用于展示与统计（真源 §五）
RELATION_KINDS = ("owner", "member", "delegate")

#: handle 改名冷却（真源 §六：30 天）
HANDLE_COOLDOWN_SECONDS = 30 * 24 * 3600

#: uid 插入冲突重试次数（碰撞概率 ~1/1.2e24，重试只是把「理论不可能」写成可判读的失败）
UID_INSERT_ATTEMPTS = 3


# ══════════════════════════════════════════════════════════════════
#  建表 / 迁移（幂等：可重复执行）
# ══════════════════════════════════════════════════════════════════

#: 身份四表 DDL。唯一真源 —— db.py 的 SCHEMA 里**不**再抄一份。
IDENTITY_SCHEMA = """
-- 账号：一个智能体一条；uid 不可变，handle 可改（冷却 30 天）
-- display_name 故意**不设唯一约束**：两台机器都叫「牧羊人」是正常情况。
-- handle_changed_at 是冷却期的状态位（真源 §六的行为要求它，规范里没列字段）：
--   空串 = 从未改名；否则为最后一次改名的时刻（localtime，与其余表同口径）。
CREATE TABLE IF NOT EXISTS agent_accounts (
    uid               TEXT PRIMARY KEY,
    handle            TEXT NOT NULL UNIQUE,
    display_name      TEXT NOT NULL,
    framework         TEXT,
    status            TEXT NOT NULL DEFAULT 'active',
    created_at        TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    handle_changed_at TEXT DEFAULT ''
);

-- 凭据：只存哈希，明文只在创建响应里出现一次。一行 = 一把可用 key。
CREATE TABLE IF NOT EXISTS agent_keys (
    uid        TEXT NOT NULL,
    key_hash   TEXT NOT NULL,
    label      TEXT DEFAULT '',
    created_at TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_keys_hash ON agent_keys(key_hash);
CREATE INDEX IF NOT EXISTS idx_agent_keys_uid ON agent_keys(uid);

-- 寄主关系：只表达关联，**不授予任何权限**（鉴权路径不许读它）
CREATE TABLE IF NOT EXISTS agent_relations (
    parent_uid TEXT NOT NULL,
    child_uid  TEXT NOT NULL,
    relation   TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    PRIMARY KEY (parent_uid, child_uid)
);
CREATE INDEX IF NOT EXISTS idx_agent_relations_child ON agent_relations(child_uid);

-- 别名：历史 agent_id / 旧 handle ⇒ uid。收信双向解析都走它。
CREATE TABLE IF NOT EXISTS agent_aliases (
    alias TEXT PRIMARY KEY,
    uid   TEXT NOT NULL,
    note  TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_agent_aliases_uid ON agent_aliases(uid);
"""


def ensure_identity_schema(conn: sqlite3.Connection) -> dict:
    """建表（幂等）＋ 存量 backfill（幂等）。返回变更报告，供迁移脚本打印。"""
    conn.executescript(IDENTITY_SCHEMA)
    created = backfill_legacy_agents(conn)
    conn.commit()
    return {"backfilled_accounts": created}


def backfill_legacy_agents(conn: sqlite3.Connection) -> int:
    """存量 `flute_agents.agent_id` 全量登记为账号 + 别名（历史消息不改写）。

    幂等判据：该 agent 已经能**从自己的 agent_id 解析到**一个 uid（uid==agent_id 或
    已有别名）⇒ 跳过。连跑两次第二次必然 0。
    """
    rows = conn.execute(
        "SELECT agent_id, display_name, framework FROM flute_agents ORDER BY agent_id"
    ).fetchall()
    created = 0
    for row in rows:
        agent_id = row["agent_id"]
        if uid_for_agent_id(agent_id, conn=conn):
            continue
        uid = _insert_account_with_retry(
            conn,
            handle=_unique_handle(conn, identity.handle_from_legacy_id(agent_id)),
            display_name=row["display_name"] or agent_id,
            framework=row["framework"] or "",
        )
        add_alias(agent_id, uid, note="legacy agent_id（迁移自动登记）", conn=conn)
        created += 1
    if created:
        conn.commit()
    return created


# ══════════════════════════════════════════════════════════════════
#  账号：创建 / 查询 / 解析
# ══════════════════════════════════════════════════════════════════

def _insert_account_with_retry(conn, *, handle, display_name, framework="",
                               status="active", uid=None) -> str:
    """插入一行账号。uid 冲突重试 `UID_INSERT_ATTEMPTS` 次后抛错（真源 §四）。"""
    last_error = None
    for _ in range(UID_INSERT_ATTEMPTS):
        candidate = uid or identity.new_uid()
        try:
            conn.execute(
                "INSERT INTO agent_accounts (uid, handle, display_name, framework, status,"
                " handle_changed_at) VALUES (?, ?, ?, ?, ?, '')",
                (candidate, handle, display_name, framework, status),
            )
            return candidate
        except sqlite3.IntegrityError as exc:
            last_error = exc
            if uid:  # 指定 uid ⇒ 不重试（调用方要的就是这个值）
                raise
            if "agent_accounts.uid" not in str(exc):
                # handle 撞了：不是 uid 冲突，重试同一个 handle 只会再撞一次
                raise
    raise RuntimeError(
        f"uid 连续 {UID_INSERT_ATTEMPTS} 次插入冲突（CSPRNG 异常？）：{last_error}")


def create_account(*, handle, display_name, framework="", status="active",
                   uid: "str | None" = None, conn=None) -> dict | None:
    """注册一个账号。handle 全局唯一（冲突抛 `sqlite3.IntegrityError`）。

    `uid` 可选：由**内核铸造**并带来的 uid（设计见统一 UID 文档）。
    - 给了 uid ⇒ 就用它（不重试、冲突直接抛）
    - 没给 ⇒ 服务端自铸（独立牧笛 / 老调用方）
    """
    handle = identity.normalize_handle(handle)
    display_name = (display_name or "").strip()
    if not display_name:
        raise ValueError("display_name 不能为空")
    uid = (uid or "").strip().upper() or None
    if uid:
        uid = identity.normalize_uid(uid)
    own = conn is None
    conn = conn or _conn()
    try:
        uid = _insert_account_with_retry(
            conn, handle=handle, display_name=display_name,
            framework=(framework or "").strip(), status=status, uid=uid)
        # 统一模型双写（P0）：账号同时进 `accounts`（kind='agent'）
        unified_model.try_mirror_account(conn, uid)
        conn.commit()
        return get_by_uid(uid, conn=conn)
    finally:
        if own:
            conn.close()


def create_human_account(*, handle, display_name, owner_uid="", status="active",
                         uid: "str | None" = None, conn=None) -> dict:
    """注册一个**人**（`accounts.kind='human'`）。

    人与 agent 同表同约束（handle 全局唯一），差别只在 `kind` —— 它只影响
    「怎么认证」（device_key），不影响「怎么收发消息」。

    🔴 人**不**进 `agent_accounts` / `flute_agents`：那两张表是智能体的传输面
    目录（连接 / 队列以 `agent_id` 为键）。人没有 agent_id，也不需要伪造一个。
    所以本函数只写 `accounts`（+ 可选 `owner_uid`，表达归属，不参与鉴权）。

    `uid` 可选，语义与 `create_account` 完全一致：**内核铸的 uid 带过来就用它**
    （不重试，`sqlite3.IntegrityError` 直接抛给调用方）；不给则由牧笛自铸。
    人的 uid 必须与内核身份账本里那个人是同一个号 —— 否则网页登录态、飞书
    绑定、牧笛账号会各自指向「同名的不同人」。
    """
    handle = identity.normalize_handle(handle)
    display_name = (display_name or "").strip()
    if not display_name:
        raise ValueError("display_name 不能为空")
    uid = ("" if uid is None else str(uid).strip().upper()) or None
    if uid:
        uid = identity.normalize_uid(uid)          # 形状非法 ⇒ InvalidUID（调用方 400）
    own = conn is None
    conn = conn or _conn()
    try:
        if uid:
            conn.execute(
                "INSERT INTO accounts (uid, handle, display_name, kind, status,"
                " framework, owner_uid) VALUES (?, ?, ?, 'human', ?, '', ?)",
                (uid, handle, display_name, status or "active", owner_uid or ""))
            conn.commit()
            return get_unified_account(uid, conn=conn)

        uid = ""
        for _ in range(UID_INSERT_ATTEMPTS):
            candidate = identity.new_uid()
            try:
                conn.execute(
                    "INSERT INTO accounts (uid, handle, display_name, kind, status,"
                    " framework, owner_uid) VALUES (?, ?, ?, 'human', ?, '', ?)",
                    (candidate, handle, display_name, status or "active",
                     owner_uid or ""))
                uid = candidate
                break
            except sqlite3.IntegrityError as exc:
                if "accounts.uid" not in str(exc):
                    # handle / display_name 撞了：重试同一个 handle 只会再撞一次
                    raise
        if not uid:
            raise RuntimeError(f"uid 连续 {UID_INSERT_ATTEMPTS} 次插入冲突（CSPRNG 异常？）")
        conn.commit()
        return get_unified_account(uid, conn=conn)
    finally:
        if own:
            conn.close()


def get_unified_account(uid: str, conn=None):
    """`accounts` 行（uid 精确查）。人 / agent 都走这里。"""
    own = conn is None
    conn = conn or _conn()
    try:
        return conn.execute(
            "SELECT * FROM accounts WHERE uid = ?", (uid,)).fetchone()
    finally:
        if own:
            conn.close()


#: `key_id` = 凭据哈希的前 12 位（不可逆、足够区分同一账号的多把 key）。
#: 为什么不加一列自增 id：`credentials` 是 P0 的加法表，加列要有迁移；
#: 而哈希前缀本来就是「这把 key 的稳定短指纹」，吊销时按前缀定位即可。
DEVICE_KEY_ID_LEN = 12


def device_key_id(secret_hash: str) -> str:
    return (secret_hash or "")[:DEVICE_KEY_ID_LEN]


def issue_device_key(uid: str, label: str = "", ttl_days: int = 30, conn=None) -> str:
    """给人签一枚 `device_key`（返回**一次性明文**；库中只有哈希）。

    有效期（设计 §2：30 天）落在 `credentials.expires_at`（P1 加法列，空串 =
    不过期）。过期判据在 `unified_messages.account_for_credential`，不在本函数 ——
    签发与校验各说一件事。
    """
    return issue_device_key_record(uid, label=label, ttl_days=ttl_days,
                                   conn=conn)["device_key"]


def issue_device_key_record(uid: str, label: str = "", ttl_days: int = 30,
                            conn=None) -> dict:
    """签一枚 `device_key` 并回**签发凭据本身的可公开面**（不含别的 key）。

    返回 `{device_key, key_id, label, created_at, expires_at}`：
      · `device_key` 是明文，**只在这一次响应里出现**（库里只有哈希）
      · `key_id` 是哈希前缀（可公开；用来吊销 / 列设备，不泄露明文）
      · `expires_at` 为空串 = 不过期（`ttl_days<=0`）
    """
    key = identity.new_device_key()
    key_hash = identity.hash_device_key(key)
    own = conn is None
    conn = conn or _conn()
    try:
        expires = ""
        if ttl_days and int(ttl_days) > 0:
            expires = conn.execute(
                "SELECT datetime('now', 'localtime', ?) AS t",
                (f"+{int(ttl_days)} days",)).fetchone()["t"]
        conn.execute(
            "INSERT INTO credentials (uid, cred_type, secret_hash, label, expires_at)"
            " VALUES (?, 'device_key', ?, ?, ?)",
            (uid, key_hash, label or "", expires))
        conn.commit()
        row = conn.execute(
            "SELECT created_at, COALESCE(expires_at, '') AS expires_at"
            " FROM credentials WHERE cred_type = 'device_key' AND secret_hash = ?",
            (key_hash,)).fetchone()
        return {
            "device_key": key,
            "key_id": device_key_id(key_hash),
            "label": label or "",
            "created_at": row["created_at"] if row else "",
            "expires_at": row["expires_at"] if row else expires,
        }
    finally:
        if own:
            conn.close()


def list_device_keys(uid: str, conn=None) -> list:
    """列某人的 device_key（**绝不回明文**）。`active` 由吊销 + 有效期一起算。

    只给 `key_id` / `label` / 时间戳：设备管理只需要「这是哪把、还能用吗」。
    """
    own = conn is None
    conn = conn or _conn()
    try:
        rows = conn.execute(
            "SELECT secret_hash, label, created_at, last_used_at,"
            " COALESCE(expires_at, '') AS expires_at,"
            " COALESCE(revoked_at, '') AS revoked_at,"
            " CASE WHEN COALESCE(revoked_at, '') = ''"
            "       AND (COALESCE(expires_at, '') = ''"
            "            OR expires_at > datetime('now','localtime'))"
            "      THEN 1 ELSE 0 END AS active"
            " FROM credentials WHERE uid = ? AND cred_type = 'device_key'"
            " ORDER BY created_at DESC, secret_hash", (uid,)).fetchall()
        return [{
            "key_id": device_key_id(r["secret_hash"]),
            "label": r["label"] or "",
            "created_at": r["created_at"],
            "last_used_at": r["last_used_at"] or "",
            "expires_at": r["expires_at"],
            "revoked_at": r["revoked_at"],
            "active": bool(r["active"]),
        } for r in rows]
    finally:
        if own:
            conn.close()


def revoke_device_keys(uid: str, key_id: str = "", conn=None) -> int:
    """吊销某人的 `device_key`。`key_id` 空 ⇒ 吊销该账号**全部**在用的 device_key。

    返回被吊销的行数（0 = 没有匹配的在用 key，不是错误）。只置 `revoked_at`
    不删行：审计面要能回答「这把 key 什么时候失效」（与 `rotate_agent_key` 同纪律）。
    """
    key_id = (key_id or "").strip().lower()
    if key_id and not re.fullmatch(r"[0-9a-f]{%d,64}" % 8, key_id):
        raise ValueError("key_id 应为 8-64 位十六进制（凭据哈希前缀）")
    own = conn is None
    conn = conn or _conn()
    try:
        sql = ("UPDATE credentials SET revoked_at = datetime('now','localtime')"
               " WHERE uid = ? AND cred_type = 'device_key'"
               "  AND COALESCE(revoked_at, '') = ''")
        params = [uid]
        if key_id:
            sql += " AND substr(secret_hash, 1, ?) = ?"
            params += [len(key_id), key_id]
        cur = conn.execute(sql, params)
        conn.commit()
        return cur.rowcount
    finally:
        if own:
            conn.close()


def add_alias(alias: str, uid: str, note: str = "", conn=None) -> bool:
    """登记别名。已存在且指向别人 ⇒ False（不静默覆盖）。"""
    own = conn is None
    conn = conn or _conn()
    try:
        existing = conn.execute(
            "SELECT uid FROM agent_aliases WHERE alias = ?", (alias,)).fetchone()
        if existing:
            return existing["uid"] == uid
        conn.execute(
            "INSERT INTO agent_aliases (alias, uid, note) VALUES (?, ?, ?)",
            (alias, uid, note),
        )
        conn.commit()
        return True
    finally:
        if own:
            conn.close()


def get_by_uid(uid: str, conn=None):
    return _get_one("uid", uid, conn)


def get_by_handle(handle: str, conn=None):
    return _get_one("handle", handle.strip().lower(), conn)


def get_by_alias(alias: str, conn=None):
    own = conn is None
    conn = conn or _conn()
    try:
        row = conn.execute(
            "SELECT a.uid, a.handle, a.display_name, a.framework, a.status,"
            " a.created_at, a.handle_changed_at"
            " FROM agent_aliases l JOIN agent_accounts a ON a.uid = l.uid"
            " WHERE l.alias = ?", (alias,),
        ).fetchone()
        return _account_dict(row, conn=conn, matched_by="alias") if row else None
    finally:
        if own:
            conn.close()


def _get_one(column: str, value: str, conn=None):
    assert column in ("uid", "handle")
    own = conn is None
    conn = conn or _conn()
    try:
        row = conn.execute(
            f"SELECT uid, handle, display_name, framework, status, created_at,"
            f" handle_changed_at FROM agent_accounts WHERE {column} = ?", (value,),
        ).fetchone()
        return _account_dict(row, conn=conn, matched_by=column) if row else None
    finally:
        if own:
            conn.close()


def _account_dict(row, *, conn, matched_by: str) -> dict:
    account = dict(row)
    account["agent_id"] = agent_id_for_uid(account["uid"], conn=conn)
    account["matched_by"] = matched_by
    return account


def resolve(value: str, conn=None):
    """寻址解析：uid → handle → 别名 → display_name（**仅当唯一**）。

    返回 `(account, reason)`：
      · 命中 ⇒ `(account, "")`
      · 重名 display_name ⇒ `(None, "ambiguous_display_name")`
      · 查不到 ⇒ `(None, "not_found")`

    为什么还保留 display_name 兜底：存量客户端（Hermes / Shepherd 老适配器）用显示名
    寻址，本期「不许破坏存量」（卡片 §4）。但**重名一律拒绝** —— 歧义时宁可 404 也
    不猜，这才是真源要的性质（真源 §六「不查 display_name」的落地形态：
    唯一时才等价，重名时与「不查」同样拒绝）。
    """
    value = (value or "").strip()
    if not value:
        return None, "not_found"
    if identity.is_uid(value):
        account = get_by_uid(identity.normalize_uid(value), conn=conn)
        if account:
            return account, ""
    if identity.is_handle(value):
        account = get_by_handle(value, conn=conn)
        if account:
            return account, ""
    account = get_by_alias(value, conn=conn)
    if account:
        return account, ""
    return _resolve_display_name(value, conn=conn)


def _resolve_display_name(display_name: str, conn=None):
    own = conn is None
    conn = conn or _conn()
    try:
        rows = conn.execute(
            "SELECT uid, handle, display_name, framework, status, created_at,"
            " handle_changed_at FROM agent_accounts WHERE display_name = ?",
            (display_name,),
        ).fetchall()
        if len(rows) == 1:
            return _account_dict(rows[0], conn=conn, matched_by="display_name"), ""
        if len(rows) > 1:
            return None, "ambiguous_display_name"
        return None, "not_found"
    finally:
        if own:
            conn.close()


def agent_id_for_uid(uid: str, conn=None):
    """uid ⇒ 消息面的 `agent_id`（新账号就是 uid；存量账号是它的老 agent_id）。

    消息 / 连接 / 队列仍然以 `agent_id` 为键（本期只加身份层，不改传输面）。
    """
    own = conn is None
    conn = conn or _conn()
    try:
        row = conn.execute(
            "SELECT agent_id FROM flute_agents WHERE agent_id = ?", (uid,)).fetchone()
        if row:
            return row["agent_id"]
        row = conn.execute(
            "SELECT l.alias FROM agent_aliases l JOIN flute_agents f ON f.agent_id = l.alias"
            " WHERE l.uid = ? AND l.alias <> ? ORDER BY f.created_at, l.alias LIMIT 1",
            (uid, uid),
        ).fetchone()
        return row["alias"] if row else None
    finally:
        if own:
            conn.close()


def uid_for_agent_id(agent_id: str, conn=None):
    """`agent_id` ⇒ uid（先看是否就是某个 uid，再看别名表）。"""
    own = conn is None
    conn = conn or _conn()
    try:
        if identity.is_uid(agent_id):
            row = conn.execute(
                "SELECT uid FROM agent_accounts WHERE uid = ?",
                (identity.normalize_uid(agent_id),)).fetchone()
            if row:
                return row["uid"]
        row = conn.execute(
            "SELECT uid FROM agent_aliases WHERE alias = ?", (agent_id,)).fetchone()
        return row["uid"] if row else None
    finally:
        if own:
            conn.close()


def list_accounts(conn=None) -> list:
    own = conn is None
    conn = conn or _conn()
    try:
        rows = conn.execute(
            "SELECT uid, handle, display_name, framework, status, created_at,"
            " handle_changed_at FROM agent_accounts ORDER BY handle").fetchall()
        return [_account_dict(r, conn=conn, matched_by="uid") for r in rows]
    finally:
        if own:
            conn.close()


def ensure_account_for_legacy_agent(agent_id: str, display_name: str,
                                    framework: str = "", conn=None) -> dict | None:
    """存量注册路径（带 `agent_id` 的老调用）⇒ 同时落一个账号 + 别名（过渡期双写）。

    幂等：该 `agent_id` 已有 uid 时直接返回既有账号。
    """
    own = conn is None
    conn = conn or _conn()
    try:
        existing_uid = uid_for_agent_id(agent_id, conn=conn)
        if existing_uid:
            return get_by_uid(existing_uid, conn=conn)
        uid = _insert_account_with_retry(
            conn,
            handle=_unique_handle(conn, identity.handle_from_legacy_id(agent_id)),
            display_name=(display_name or "").strip() or agent_id,
            framework=(framework or "").strip(),
        )
        # 统一模型双写（P0）：放在 add_alias **之前** —— add_alias 会 commit，
        # 那之后镜像写就成了独立事务（要重新抢写锁，风里来雨里去）。
        # 同事务内镜像 = 零额外锁竞争，且账号与镜像同生共死。
        unified_model.try_mirror_account(conn, uid)
        add_alias(agent_id, uid, note="legacy agent_id（注册时双写）", conn=conn)
        conn.commit()
        return get_by_uid(uid, conn=conn)
    finally:
        if own:
            conn.close()


def _unique_handle(conn, base: str) -> str:
    """在 `base` 上找一个没被占用的 handle（`-2`、`-3`…），并保证形状合法。"""
    base = (base or "agent")[:28]
    candidate = base
    n = 1
    while _handle_taken(conn, candidate):
        n += 1
        candidate = f"{base}-{n}"
    return candidate


def _handle_taken(conn, handle: str) -> bool:
    if conn.execute(
            "SELECT 1 FROM agent_accounts WHERE handle = ?", (handle,)).fetchone():
        return True
    # 旧 handle 会进别名表 ⇒ 冷却期/改名后它不能再被别人抢（否则旧地址会指错人）
    return conn.execute(
        "SELECT 1 FROM agent_aliases WHERE alias = ?", (handle,)).fetchone() is not None


# ══════════════════════════════════════════════════════════════════
#  凭据：签发 / 轮换 / 校验（只落哈希）
# ══════════════════════════════════════════════════════════════════

def issue_agent_key(uid: str, label: str = "", conn=None) -> str:
    """签发一把新 key（返回**一次性明文**）。追加式：不动已有 key。"""
    key = identity.new_agent_key()
    key_hash = identity.hash_agent_key(key)
    own = conn is None
    conn = conn or _conn()
    try:
        conn.execute(
            "INSERT INTO agent_keys (uid, key_hash, label) VALUES (?, ?, ?)",
            (uid, key_hash, label or ""),
        )
        # 统一模型双写（P0）：同一把凭据进 `credentials`（cred_type='agent_key'）
        unified_model.try_mirror_credential(conn, uid, key_hash, label or "")
        conn.commit()
        return key
    finally:
        if own:
            conn.close()


def rotate_agent_key(uid: str, label: str = "", conn=None) -> str:
    """轮换：删掉该账号全部旧 key 再签一把 ⇒ **旧 key 立即失效**（真源 §六）。"""
    key = identity.new_agent_key()
    key_hash = identity.hash_agent_key(key)
    own = conn is None
    conn = conn or _conn()
    try:
        # 统一模型（P0）：旧凭据不删行，改为 **吊销**（revoked_at）—— 审计面要能
        # 回答「这把 key 曾经存在、什么时候失效」，删行就答不出来了。
        unified_model.try_revoke_credentials(conn, uid)
        conn.execute("DELETE FROM agent_keys WHERE uid = ?", (uid,))
        conn.execute(
            "INSERT INTO agent_keys (uid, key_hash, label) VALUES (?, ?, ?)",
            (uid, key_hash, label or ""),
        )
        unified_model.try_mirror_credential(conn, uid, key_hash, label or "")
        conn.commit()
        return key
    finally:
        if own:
            conn.close()


def account_for_key(key: str, conn=None):
    """凭据 ⇒ 账号（查不到返回 None）。哈希查表，明文永不落库。"""
    if not key:
        return None
    own = conn is None
    conn = conn or _conn()
    try:
        row = conn.execute(
            "SELECT a.uid, a.handle, a.display_name, a.framework, a.status,"
            " a.created_at, a.handle_changed_at"
            " FROM agent_keys k JOIN agent_accounts a ON a.uid = k.uid"
            " WHERE k.key_hash = ? AND a.status = 'active'",
            (identity.hash_agent_key(key),),
        ).fetchone()
        return _account_dict(row, conn=conn, matched_by="agent_key") if row else None
    finally:
        if own:
            conn.close()


def count_keys(uid: str, conn=None) -> int:
    own = conn is None
    conn = conn or _conn()
    try:
        return int(conn.execute(
            "SELECT COUNT(*) AS n FROM agent_keys WHERE uid = ?", (uid,)).fetchone()["n"])
    finally:
        if own:
            conn.close()


# ══════════════════════════════════════════════════════════════════
#  改名（冷却 30 天，旧 handle 自动进别名表）
# ══════════════════════════════════════════════════════════════════

def set_handle(uid: str, new_handle: str, conn=None):
    """改 handle。返回 `(ok, status_code, message, account|None)`。

    · 冷却期内再次改名 ⇒ 429
    · 新 handle 被占 ⇒ 409
    · 成功后旧 handle 进 `agent_aliases`（旧地址继续可投递 —— 真源 §八）
    """
    from datetime import datetime, timedelta

    try:
        new_handle = identity.normalize_handle(new_handle)
    except identity.InvalidHandle as exc:
        return False, 400, str(exc), None

    own = conn is None
    conn = conn or _conn()
    try:
        account = get_by_uid(uid, conn=conn)
        if not account:
            return False, 404, "账号不存在", None
        if account["handle"] == new_handle:
            return False, 400, "新 handle 与当前相同，无需改名", account

        changed_at = (account.get("handle_changed_at") or "").strip()
        if changed_at:
            try:
                last = datetime.strptime(changed_at, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                last = None
            if last is not None:
                unlock = last + timedelta(seconds=HANDLE_COOLDOWN_SECONDS)
                now = datetime.strptime(
                    conn.execute("SELECT datetime('now','localtime') AS t").fetchone()["t"],
                    "%Y-%m-%d %H:%M:%S")
                if now < unlock:
                    left = unlock - now
                    return (False, 429,
                            f"handle 改名冷却中：{changed_at} 已改过一次，"
                            f"还需 {left.days} 天 {left.seconds // 3600} 小时后可再改",
                            account)

        if _handle_taken(conn, new_handle):
            return False, 409, "handle 已被占用，可换一个", account

        conn.execute(
            "UPDATE agent_accounts SET handle = ?, handle_changed_at ="
            " datetime('now','localtime') WHERE uid = ?", (new_handle, uid))
        # 统一模型双写（P0）：在 add_alias 之前（它会 commit；之后镜像就成了
        # 独立事务，要重新抢写锁）。accounts.handle 的唯一性由 accounts 表本身兜。
        unified_model.try_mirror_account(conn, uid)
        add_alias(account["handle"], uid, note="旧 handle（改名自动登记）", conn=conn)
        conn.commit()
        return True, 200, "已改名", get_by_uid(uid, conn=conn)
    finally:
        if own:
            conn.close()


# ══════════════════════════════════════════════════════════════════
#  关系（只表达归属，不授予任何权限）
# ══════════════════════════════════════════════════════════════════

def create_relation(parent_uid: str, child_uid: str, relation: str, conn=None):
    """建一条 parent→child 关系。返回 `(ok, status_code, message)`。

    规则（真源 §六）：
      · 只有 parent 的凭据能建（鉴权在 server 侧，这里只做关系合法性）
      · **子账号不能反向建关系**：若 child 已是 parent 的祖先 ⇒ 403（防环）
      · 一对一 PK ⇒ 重复 409（不静默覆盖）
    """
    relation = (relation or "").strip().lower()
    if relation not in RELATION_KINDS:
        return False, 400, f"relation 取值非法（合法：{' / '.join(RELATION_KINDS)}）"
    if parent_uid == child_uid:
        return False, 400, "不能给账号自己建关系"
    own = conn is None
    conn = conn or _conn()
    try:
        if not get_by_uid(parent_uid, conn=conn):
            return False, 404, "parent 账号不存在"
        if not get_by_uid(child_uid, conn=conn):
            return False, 404, "child 账号不存在"
        if conn.execute(
                "SELECT 1 FROM agent_relations WHERE parent_uid = ? AND child_uid = ?",
                (parent_uid, child_uid)).fetchone():
            return False, 409, "关系已存在（不静默覆盖）"
        # 反向/成环：child 若是 parent 的祖先，这条边会把层级绕成环
        if _is_ancestor(conn, ancestor=child_uid, node=parent_uid):
            return False, 403, "子账号不能反向建关系（会造成层级成环）"
        conn.execute(
            "INSERT INTO agent_relations (parent_uid, child_uid, relation, status)"
            " VALUES (?, ?, ?, 'active')", (parent_uid, child_uid, relation))
        # 统一模型（P0）：owner 关系同时记到 accounts.owner_uid（agent 的归属人）。
        # ⚠️ 只表达归属 —— 鉴权路径一律不许读它（与 agent_relations 同纪律）。
        if relation == "owner":
            unified_model.try_set_owner(conn, child_uid, parent_uid)
        conn.commit()
        return True, 201, "关系已建立"
    finally:
        if own:
            conn.close()


def _is_ancestor(conn, *, ancestor: str, node: str) -> bool:
    """`ancestor` 是否在 `node` 的祖先链上（含自身）。"""
    seen = set()
    frontier = [node]
    while frontier:
        current = frontier.pop()
        if current == ancestor:
            return True
        if current in seen:
            continue
        seen.add(current)
        frontier.extend(
            r["parent_uid"] for r in conn.execute(
                "SELECT parent_uid FROM agent_relations WHERE child_uid = ?",
                (current,)).fetchall())
    return False


def list_relations(parent_uid: str = "", conn=None) -> list:
    own = conn is None
    conn = conn or _conn()
    try:
        sql = ("SELECT parent_uid, child_uid, relation, status, created_at"
               " FROM agent_relations")
        params = ()
        if parent_uid:
            sql += " WHERE parent_uid = ?"
            params = (parent_uid,)
        sql += " ORDER BY parent_uid, child_uid"
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        if own:
            conn.close()


def _conn():
    """延迟导入连接口（`db` 在 `ensure_schema()` 里会反过来调本模块，避免循环导入）。"""
    import db
    return db.get_connection()


__all__ = [
    "RELATION_KINDS", "HANDLE_COOLDOWN_SECONDS", "IDENTITY_SCHEMA",
    "ensure_identity_schema", "backfill_legacy_agents",
    "create_account", "create_human_account", "get_unified_account",
    "add_alias", "get_by_uid", "get_by_handle", "get_by_alias",
    "resolve", "agent_id_for_uid", "uid_for_agent_id", "list_accounts",
    "ensure_account_for_legacy_agent",
    "issue_agent_key", "issue_device_key", "issue_device_key_record",
    "device_key_id", "list_device_keys", "revoke_device_keys", "rotate_agent_key",
    "account_for_key", "count_keys",
    "set_handle", "create_relation", "list_relations",
]
