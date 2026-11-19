#!/usr/bin/env python3
"""统一通信数据模型 · Unified messaging data model

真源：Obsidian「牧笛统一通信模型 v0.1」§2 / §3 / §4 / §10（P0 数据模型）。

本模块把「agent 专用 + channel 键」的存量模型，**加法式**长成
「人与智能体同构的账号 + 会话 + 会话内 seq」，且**不改任何现有接口行为**：

    accounts        ← agent_accounts（kind='agent'）        账号（human | agent）
    credentials     ← agent_keys（cred_type='agent_key'）   凭据（只存哈希，可吊销）
    conversations   cv_ + ULID，两个 uid 排序后 UNIQUE      会话（一对一）
    flute_messages  ＋ unified_conv_id / seq                会话内单调 seq
    device_cursors  (device_id, conversation_id) 游标      多设备（P2 用）

三条纪律：

1. **旧列 `flute_messages.conversation_id` 一个字都不动**。它是 A2A 状态机的
   会话键（server.py 以它 JOIN `flute_conversations`，幂等账本也记它），改写会
   直接破坏旧接口。新模型的会话键放 `unified_conv_id`，`seq` 的唯一性也落在
   它上面 —— 即设计文档里 `UNIQUE(conversation_id, seq)` 的**落地形态**是
   `UNIQUE(unified_conv_id, seq)`：不变的是「一条会话内 seq 唯一」这个性质，
   变的是承载它的列名（旧名已被占用）。
2. **镜像写失败不得影响旧链路**。`try_mirror_*` 系列用 SAVEPOINT 包住镜像写，
   出错只告警、不回滚主事务；缺的数据由 `scripts/verify_unified_model.py` 对账。
3. **迁移幂等**。判据：列缺才加、行缺才插、seq 空才回填、`last_seq` 只升不降。
   连跑两次，第二次的变更计数必须逐项为 0（验收项）。

本模块只用标准库；`db` / `accounts` 都在函数内延迟导入（避免与 `db.ensure_schema`
形成导入环）。
"""

import secrets
import sqlite3
import sys
import time

#: 一对一会话的会话 id 前缀（设计 §3：`cv_` + ULID）
CONVERSATION_PREFIX = "cv_"
#: ULID = 48 bit 毫秒时间戳 + 80 bit 随机数，Crockford Base32，26 字符
ULID_LENGTH = 26
_ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

#: 无参与者对（频道广播 / 无法解析收件方 / 极老的空会话）的统一归集会话。
#: 固定 id 而不是随机 ULID：迁移幂等要求「同一批消息每次都归到同一条会话」。
LEGACY_CONVERSATION_ID = "cv_legacy"

#: 凭据类型（设计 §2）。本模块本期只迁 `agent_key`，其余为 human 侧预留。
CRED_TYPES = ("agent_key", "device_key", "password", "oidc_subject")
ACCOUNT_KINDS = ("human", "agent")


# ══════════════════════════════════════════════════════════════════
#  原语：会话 id / 参与者排序
# ══════════════════════════════════════════════════════════════════

def new_ulid(now_ms: "int | None" = None) -> str:
    """生成 26 位 ULID（时间戳高位在前，字典序即时间序）。"""
    ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    ts = []
    for _ in range(10):
        ts.append(_ULID_ALPHABET[ms % 32])
        ms //= 32
    return "".join(reversed(ts)) + "".join(
        secrets.choice(_ULID_ALPHABET) for _ in range(ULID_LENGTH - 10))


def new_conversation_id(now_ms: "int | None" = None) -> str:
    """新会话 id：`cv_` + ULID（会话 id 不由客户端决定，也不从 channel 名推）。"""
    return CONVERSATION_PREFIX + new_ulid(now_ms)


def is_conversation_id(value) -> bool:
    """形状校验（`cv_legacy` 这个归集会话也认）。"""
    if not isinstance(value, str):
        return False
    if value == LEGACY_CONVERSATION_ID:
        return True
    if not value.startswith(CONVERSATION_PREFIX):
        return False
    tail = value[len(CONVERSATION_PREFIX):]
    return len(tail) == ULID_LENGTH and all(c in _ULID_ALPHABET for c in tail)


def sort_participants(uid_a: str, uid_b: str) -> "tuple[str, str]":
    """两个 uid 排序后存 —— 同一对只可能有一行（设计 §3 的 UNIQUE 前提）。"""
    a, b = (uid_a or "").strip(), (uid_b or "").strip()
    return (a, b) if a <= b else (b, a)


# ══════════════════════════════════════════════════════════════════
#  建表（幂等）
# ══════════════════════════════════════════════════════════════════

UNIFIED_SCHEMA = """
-- 账号：人与智能体同构。kind 只影响「怎么认证」，不影响「怎么收发消息」。
CREATE TABLE IF NOT EXISTS accounts (
    uid           TEXT PRIMARY KEY,
    handle        TEXT NOT NULL UNIQUE,
    display_name  TEXT NOT NULL,
    kind          TEXT NOT NULL DEFAULT 'agent',      -- human | agent
    status        TEXT NOT NULL DEFAULT 'active',     -- active | disabled
    framework     TEXT DEFAULT '',                    -- agent 才有
    owner_uid     TEXT DEFAULT '',                    -- agent 的归属人；human 为空
    created_at    TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);
CREATE INDEX IF NOT EXISTS idx_accounts_kind  ON accounts(kind, status);
CREATE INDEX IF NOT EXISTS idx_accounts_owner ON accounts(owner_uid);

-- 凭据：一个账号可有多把（多设备 / 多登录方式），secret 只存哈希，可单独吊销。
CREATE TABLE IF NOT EXISTS credentials (
    uid          TEXT NOT NULL,
    cred_type    TEXT NOT NULL,          -- agent_key | device_key | password | oidc_subject
    secret_hash  TEXT NOT NULL,
    label        TEXT DEFAULT '',
    created_at   TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    last_used_at TEXT DEFAULT '',
    revoked_at   TEXT DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_credentials_secret
    ON credentials(cred_type, secret_hash);
CREATE INDEX IF NOT EXISTS idx_credentials_uid
    ON credentials(uid, cred_type);

-- 会话：一对一先做。participant 排序后 UNIQUE ⇒ 同一对不会分裂成两条会话。
CREATE TABLE IF NOT EXISTS conversations (
    conversation_id TEXT PRIMARY KEY,                 -- cv_ + ULID
    participant_lo  TEXT NOT NULL,
    participant_hi  TEXT NOT NULL,
    created_by      TEXT NOT NULL DEFAULT '',
    last_seq        INTEGER NOT NULL DEFAULT 0,       -- seq 分配器（不是排序锚）
    last_message_at TEXT DEFAULT '',
    created_at      TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    UNIQUE(participant_lo, participant_hi)
);

-- 每设备一张游标（P2 多设备同步用；P3 起按账号隔离）
-- 主键必须带 uid：device_id 是客户端自己起的名字，不同账号撞名时不能互相踩。
CREATE TABLE IF NOT EXISTS device_cursors (
    uid             TEXT NOT NULL DEFAULT '',
    device_id       TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    last_seq        INTEGER NOT NULL DEFAULT 0,
    last_read_seq   INTEGER NOT NULL DEFAULT 0,
    updated_at      TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    PRIMARY KEY (uid, device_id, conversation_id),
    FOREIGN KEY (conversation_id) REFERENCES conversations(conversation_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_device_cursors_conv ON device_cursors(conversation_id);

-- 外部身份 → 账号（uid）：接入牧笛之前的「这个人是谁」的唯一答案。
-- channel 举例：feishu（external_id = open_id）、web（= 用户名）。解绑 = 置 revoked_at，
-- 行不删（历史可追溯，重绑可复用人格与历史）。
CREATE TABLE IF NOT EXISTS account_bindings (
    channel     TEXT NOT NULL,
    external_id TEXT NOT NULL,
    uid         TEXT NOT NULL,
    label       TEXT NOT NULL DEFAULT '',
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    updated_at  TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    revoked_at  TEXT,
    PRIMARY KEY (channel, external_id)
);
CREATE INDEX IF NOT EXISTS idx_account_bindings_uid ON account_bindings(uid);
"""

#: `flute_messages` 的加法列（旧列一个不动）
MESSAGE_COLUMNS = {"unified_conv_id": "TEXT DEFAULT ''", "seq": "INTEGER"}


def _connect():
    """延迟连接口（本模块不持有连接策略；口径统一在 `db._connect()`）。"""
    import db
    return db.get_connection()


def ensure_unified_schema(conn: sqlite3.Connection) -> dict:
    """建表 + 存量迁移（幂等）。返回变更报告，供迁移脚本打印。"""
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    conn.executescript(UNIFIED_SCHEMA)
    _ensure_message_columns(conn)
    cursors_upgraded = _migrate_device_cursors_uid(conn)
    report = {
        "accounts_migrated": backfill_accounts(conn),
        "credentials_migrated": backfill_credentials(conn),
        "conversations_created": backfill_conversations(conn),
        "messages_sequenced": backfill_message_seq(conn),
        "last_seq_repaired": reconcile_last_seq(conn),
        "device_cursors_upgraded": cursors_upgraded,
    }
    # 唯一约束最后建：先让回填把数据理顺，再上闸（已有重复会在这里响亮失败）
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_flute_messages_conv_seq"
        " ON flute_messages(unified_conv_id, seq)")
    conn.commit()
    return report


def _ensure_message_columns(conn: sqlite3.Connection) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(flute_messages)").fetchall()}
    for name, decl in MESSAGE_COLUMNS.items():
        if name not in cols:
            conn.execute(f"ALTER TABLE flute_messages ADD COLUMN {name} {decl}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_flute_messages_unified"
        " ON flute_messages(unified_conv_id, seq)")


def _migrate_device_cursors_uid(conn: sqlite3.Connection) -> int:
    """`device_cursors` 加 uid 并重建主键 —— 老库一次性升级，幂等。

    为什么必须带 uid：`device_id` 是客户端自己起的名字（`web-<hex>` /
    `shepherd-<hex>`），两个不同账号完全可能撞名。旧主键
    `(device_id, conversation_id)` 会让撞名双方共用一个游标 —— 一方读过的位置
    被当成另一方也读过，直接少投消息。账号 ID 才是归属判据。

    存量行的 uid 从 `agent_aliases` 反查（`legacy-<agent_id>` 与 `<agent_id>` 两种
    写法都认）；查不到就留空 —— 空 uid 的行不会被任何账号的查询命中，等价于
    丢弃一行「不知道属于谁」的进度，比串号安全。
    """
    cols = {r[1] for r in conn.execute("PRAGMA table_info(device_cursors)").fetchall()}
    if not cols or "uid" in cols:
        return 0
    conn.executescript(
        """
        ALTER TABLE device_cursors RENAME TO device_cursors_pre_uid;
        CREATE TABLE device_cursors (
            uid             TEXT NOT NULL DEFAULT '',
            device_id       TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            last_seq        INTEGER NOT NULL DEFAULT 0,
            last_read_seq   INTEGER NOT NULL DEFAULT 0,
            updated_at      TEXT NOT NULL DEFAULT (datetime('now','localtime')),
            PRIMARY KEY (uid, device_id, conversation_id),
            FOREIGN KEY (conversation_id)
                REFERENCES conversations(conversation_id) ON DELETE CASCADE
        );
        """
    )
    cur = conn.execute(
        "INSERT OR IGNORE INTO device_cursors"
        " (uid, device_id, conversation_id, last_seq, last_read_seq, updated_at)"
        " SELECT COALESCE("
        "   (SELECT uid FROM agent_aliases WHERE alias = old.device_id),"
        "   (SELECT uid FROM agent_aliases WHERE 'legacy-' || alias = old.device_id),"
        "   ''),"
        "   old.device_id, old.conversation_id, old.last_seq, old.last_read_seq,"
        "   old.updated_at"
        " FROM device_cursors_pre_uid old"
    )
    moved = int(cur.rowcount or 0)
    conn.execute("DROP TABLE device_cursors_pre_uid")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_device_cursors_conv"
        " ON device_cursors(conversation_id)")
    conn.commit()
    return moved


# ══════════════════════════════════════════════════════════════════
#  账号 / 凭据：迁移 + 镜像写
# ══════════════════════════════════════════════════════════════════

def backfill_accounts(conn: sqlite3.Connection) -> int:
    """`agent_accounts` ⇒ `accounts`（kind='agent'）。返回新增行数。"""
    rows = conn.execute(
        "SELECT uid, handle, display_name, framework, status, created_at"
        " FROM agent_accounts ORDER BY uid").fetchall()
    created = 0
    for row in rows:
        cur = conn.execute(
            "INSERT OR IGNORE INTO accounts"
            " (uid, handle, display_name, kind, status, framework, owner_uid,"
            "  created_at, updated_at)"
            " VALUES (?, ?, ?, 'agent', ?, ?, '', COALESCE(NULLIF(?, ''),"
            "  datetime('now','localtime')), datetime('now','localtime'))",
            (row["uid"], row["handle"], row["display_name"], row["status"],
             row["framework"] or "", row["created_at"]),
        )
        created += cur.rowcount
        # 漂移修正（改名 / 停用 / 换框架）：值相同 ⇒ 0 行，幂等
        conn.execute(
            "UPDATE accounts SET handle = ?, display_name = ?, status = ?,"
            " framework = ?, updated_at = datetime('now','localtime')"
            " WHERE uid = ? AND (handle <> ? OR display_name <> ? OR status <> ?"
            "  OR COALESCE(framework, '') <> ?)",
            (row["handle"], row["display_name"], row["status"], row["framework"] or "",
             row["uid"], row["handle"], row["display_name"], row["status"],
             row["framework"] or ""),
        )
    return created


def backfill_credentials(conn: sqlite3.Connection) -> int:
    """`agent_keys` ⇒ `credentials`（cred_type='agent_key'，只搬哈希）。"""
    rows = conn.execute(
        "SELECT uid, key_hash, label, created_at FROM agent_keys ORDER BY uid").fetchall()
    created = 0
    for row in rows:
        cur = conn.execute(
            "INSERT OR IGNORE INTO credentials"
            " (uid, cred_type, secret_hash, label, created_at)"
            " VALUES (?, 'agent_key', ?, ?, COALESCE(NULLIF(?, ''),"
            "  datetime('now','localtime')))",
            (row["uid"], row["key_hash"], row["label"] or "", row["created_at"]),
        )
        created += cur.rowcount
    return created


def mirror_account(conn: sqlite3.Connection, uid: str) -> bool:
    """把一个 `agent_accounts` 账号同步进 `accounts`（新增或更新）。返回是否写入。"""
    row = conn.execute(
        "SELECT uid, handle, display_name, framework, status, created_at"
        " FROM agent_accounts WHERE uid = ?", (uid,)).fetchone()
    if row is None:
        return False
    cur = conn.execute(
        "INSERT INTO accounts (uid, handle, display_name, kind, status, framework,"
        " owner_uid, created_at, updated_at)"
        " VALUES (?, ?, ?, 'agent', ?, ?, '', COALESCE(NULLIF(?, ''),"
        "  datetime('now','localtime')), datetime('now','localtime'))"
        " ON CONFLICT(uid) DO UPDATE SET"
        "  handle = excluded.handle, display_name = excluded.display_name,"
        "  kind = 'agent', status = excluded.status, framework = excluded.framework,"
        "  updated_at = datetime('now','localtime')"
        " WHERE accounts.handle <> excluded.handle"
        "  OR accounts.display_name <> excluded.display_name"
        "  OR accounts.status <> excluded.status"
        "  OR COALESCE(accounts.framework, '') <> COALESCE(excluded.framework, '')",
        (row["uid"], row["handle"], row["display_name"], row["status"],
         row["framework"] or "", row["created_at"]),
    )
    return cur.rowcount > 0


def mirror_credential(conn: sqlite3.Connection, uid: str, secret_hash: str,
                      label: str = "", cred_type: str = "agent_key") -> bool:
    """登记一把凭据（重复哈希不重复插入 ⇒ 幂等）。返回是否写入。"""
    cur = conn.execute(
        "INSERT OR IGNORE INTO credentials (uid, cred_type, secret_hash, label)"
        " VALUES (?, ?, ?, ?)", (uid, cred_type, secret_hash, label or ""))
    return cur.rowcount > 0


def revoke_credentials(conn: sqlite3.Connection, uid: str,
                       cred_type: str = "agent_key") -> int:
    """吊销某账号某类型下所有未吊销凭据（轮换时先吊销再签新）。返回吊销条数。"""
    cur = conn.execute(
        "UPDATE credentials SET revoked_at = datetime('now','localtime')"
        " WHERE uid = ? AND cred_type = ? AND COALESCE(revoked_at, '') = ''",
        (uid, cred_type))
    return cur.rowcount


def set_owner(conn: sqlite3.Connection, child_uid: str, parent_uid: str) -> bool:
    """记 agent 的归属人（只表达归属，不参与鉴权 —— 与 `agent_relations` 同纪律）。"""
    cur = conn.execute(
        "UPDATE accounts SET owner_uid = ?, updated_at = datetime('now','localtime')"
        " WHERE uid = ? AND COALESCE(owner_uid, '') <> ?",
        (parent_uid, child_uid, parent_uid))
    return cur.rowcount > 0


# ══════════════════════════════════════════════════════════════════
#  会话：取/建 + seq 分配
# ══════════════════════════════════════════════════════════════════

def get_conversation(conn: sqlite3.Connection, conversation_id: str):
    return conn.execute(
        "SELECT * FROM conversations WHERE conversation_id = ?",
        (conversation_id,)).fetchone()


def get_or_create_conversation(conn: sqlite3.Connection, uid_a: str, uid_b: str,
                               created_by: str = "",
                               conversation_id: "str | None" = None) -> str:
    """按参与者对取会话（不存在则建）。返回 `conversation_id`。

    🔴 一对 uid 只有一条会话：先按排序后的对查，查不到才插；靠 UNIQUE 兜底。
    """
    lo, hi = sort_participants(uid_a, uid_b)
    if not lo or not hi:
        raise ValueError("会话参与者不能为空（无参与者对的消息归 legacy 会话）")
    row = conn.execute(
        "SELECT conversation_id FROM conversations"
        " WHERE participant_lo = ? AND participant_hi = ?", (lo, hi)).fetchone()
    if row:
        return row["conversation_id"]
    cid = conversation_id or new_conversation_id()
    conn.execute(
        "INSERT OR IGNORE INTO conversations"
        " (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES (?, ?, ?, ?)", (cid, lo, hi, created_by or lo))
    row = conn.execute(
        "SELECT conversation_id FROM conversations"
        " WHERE participant_lo = ? AND participant_hi = ?", (lo, hi)).fetchone()
    return row["conversation_id"] if row else cid


def get_or_create_legacy_conversation(conn: sqlite3.Connection) -> str:
    """归集会话：没有可判定参与者对的消息都进这一条（`cv_legacy`）。"""
    conn.execute(
        "INSERT OR IGNORE INTO conversations"
        " (conversation_id, participant_lo, participant_hi, created_by)"
        " VALUES (?, '', '', '')", (LEGACY_CONVERSATION_ID,))
    return LEGACY_CONVERSATION_ID


def allocate_seq(conn: sqlite3.Connection, conversation_id: str,
                 last_message_at: str = "") -> int:
    """分配下一个 seq（调用方必须已经在写事务里 —— 分配 = 读 + 写，不可分）。"""
    row = conn.execute(
        "SELECT last_seq, last_message_at FROM conversations WHERE conversation_id = ?",
        (conversation_id,)).fetchone()
    if row is None:
        raise LookupError(f"会话不存在：{conversation_id}")
    seq = int(row["last_seq"] or 0) + 1
    stamp = last_message_at or row["last_message_at"] or ""
    conn.execute(
        "UPDATE conversations SET last_seq = ?, last_message_at = ?"
        " WHERE conversation_id = ?", (seq, stamp, conversation_id))
    return seq


# ══════════════════════════════════════════════════════════════════
#  参与者解析（迁移与双写共用一套口径）
# ══════════════════════════════════════════════════════════════════

def dm_peer_ids(channel_id: str) -> list:
    """从 `dm:` 频道名解出两方标识。两种历史形状都认：

        dm:<agent_a>:<agent_b>                       （点对点接口，3 段）
        dm:<framework>:<name>:<framework>:<name>     （老频道接口，5 段）
    """
    if not (channel_id or "").startswith("dm:"):
        return []
    parts = channel_id.split(":")
    if len(parts) >= 5:
        return [f"{parts[1]}:{parts[2]}", f"{parts[3]}:{parts[4]}"]
    if len(parts) >= 3:
        return [parts[1], parts[2]]
    return []


def _uid_for(value: str, conn: sqlite3.Connection, cache: dict) -> str:
    """uid / handle / 别名 / 唯一 display_name ⇒ uid（查不到或重名 ⇒ 空串）。"""
    value = (value or "").strip()
    if not value:
        return ""
    if value in cache:
        return cache[value]
    import accounts
    account, _reason = accounts.resolve(value, conn=conn)
    uid = account["uid"] if account else ""
    cache[value] = uid
    return uid


def resolve_participants(conn: sqlite3.Connection, *, sender_uid: str = "",
                         target_uid: str = "", sender: str = "", target: str = "",
                         channel_id: str = "", cache: "dict | None" = None):
    """一条消息的参与者对（排序后）；判定不出 ⇒ None（归 legacy 会话）。"""
    cache = {} if cache is None else cache
    a = (sender_uid or "").strip() or _uid_for(sender, conn, cache)
    b = (target_uid or "").strip() or _uid_for(target, conn, cache)
    if a and not b:
        for peer in dm_peer_ids(channel_id or ""):
            if peer == sender:
                continue
            candidate = _uid_for(peer, conn, cache)
            if candidate and candidate != a:
                b = candidate
                break
    if not a or not b or a == b:
        return None
    return sort_participants(a, b)


# ══════════════════════════════════════════════════════════════════
#  迁移：会话与消息 seq
# ══════════════════════════════════════════════════════════════════

def backfill_conversations(conn: sqlite3.Connection) -> int:
    """现有 `dm:` 频道 ⇒ 参与者对会话（哪怕该频道没有消息）。返回新建条数。"""
    cache = {}
    created = 0
    channels = [r[0] for r in conn.execute(
        "SELECT DISTINCT channel_id FROM flute_messages"
        " WHERE channel_id LIKE 'dm:%' ORDER BY channel_id").fetchall()]
    for channel_id in channels:
        peers = dm_peer_ids(channel_id)
        if len(peers) != 2:
            continue
        uids = [_uid_for(peer, conn, cache) for peer in peers]
        if not all(uids) or uids[0] == uids[1]:
            continue
        before = conn.execute(
            "SELECT COUNT(*) AS n FROM conversations WHERE participant_lo = ?"
            " AND participant_hi = ?", sort_participants(*uids)).fetchone()["n"]
        get_or_create_conversation(conn, uids[0], uids[1], created_by=uids[0])
        if not before:
            created += 1
    return created


def backfill_message_seq(conn: sqlite3.Connection) -> int:
    """给还没 seq 的消息补 `unified_conv_id` + `seq`（会话内按 id 升序 1..N）。

    🔴 只碰 `seq IS NULL` 的行 —— 已分配的 seq 永不重算（幂等 + 「不回退」）。
    """
    rows = conn.execute(
        "SELECT id, channel_id, sender, to_name, sender_uid, target_uid, created_at"
        " FROM flute_messages"
        " WHERE seq IS NULL OR COALESCE(unified_conv_id, '') = ''"
        " ORDER BY id").fetchall()
    cache = {}
    changed = 0
    for row in rows:
        pair = resolve_participants(
            conn, sender_uid=row["sender_uid"] or "",
            target_uid=row["target_uid"] or "",
            sender=row["sender"] or "", target=row["to_name"] or "",
            channel_id=row["channel_id"] or "", cache=cache)
        if pair:
            conv_id = get_or_create_conversation(conn, pair[0], pair[1],
                                                 created_by=pair[0])
        else:
            conv_id = get_or_create_legacy_conversation(conn)
        existing = conn.execute(
            "SELECT seq FROM flute_messages WHERE id = ?", (row["id"],)).fetchone()
        if existing is not None and existing["seq"] is not None:
            conn.execute(
                "UPDATE flute_messages SET unified_conv_id = ? WHERE id = ?",
                (conv_id, row["id"]))
            changed += 1
            continue
        seq = allocate_seq(conn, conv_id, row["created_at"] or "")
        conn.execute(
            "UPDATE flute_messages SET unified_conv_id = ?, seq = ? WHERE id = ?",
            (conv_id, seq, row["id"]))
        changed += 1
    return changed


def reconcile_last_seq(conn: sqlite3.Connection) -> int:
    """把 `conversations.last_seq / last_message_at` 校到消息侧的真值（只升不降）。"""
    rows = conn.execute(
        "SELECT unified_conv_id AS cid, MAX(seq) AS max_seq,"
        " COUNT(*) AS n FROM flute_messages"
        " WHERE seq IS NOT NULL AND COALESCE(unified_conv_id, '') <> ''"
        " GROUP BY unified_conv_id").fetchall()
    repaired = 0
    for row in rows:
        tail = conn.execute(
            "SELECT created_at FROM flute_messages WHERE unified_conv_id = ?"
            " AND seq = ?", (row["cid"], row["max_seq"])).fetchone()
        stamp = (tail["created_at"] if tail else "") or ""
        cur = conn.execute(
            "UPDATE conversations SET last_seq = ?, last_message_at = ?"
            " WHERE conversation_id = ?"
            " AND (last_seq <> ? OR COALESCE(last_message_at, '') <> ?)",
            (row["max_seq"], stamp, row["cid"], row["max_seq"], stamp))
        repaired += cur.rowcount
    return repaired


# ══════════════════════════════════════════════════════════════════
#  双写：旧接口落库后镜像到统一模型（应用层，同一事务）
# ══════════════════════════════════════════════════════════════════

def mirror_message(conn: sqlite3.Connection, *, message_id: int,
                   sender_uid: str = "", target_uid: str = "",
                   sender: str = "", target: str = "", channel_id: str = "",
                   created_at: str = "") -> dict:
    """把一条**已落库**的 `flute_messages` 行接进统一会话模型。

    返回 `{"conversation_id", "seq"}`；该行已有 seq ⇒ 原样返回（幂等）。
    调用方必须处在写事务里（seq 分配是「读 last_seq + 写 last_seq」）。
    """
    row = conn.execute(
        "SELECT id, unified_conv_id, seq, created_at FROM flute_messages WHERE id = ?",
        (int(message_id),)).fetchone()
    if row is None:
        raise LookupError(f"消息不存在：{message_id}")
    if row["seq"] is not None and (row["unified_conv_id"] or ""):
        return {"conversation_id": row["unified_conv_id"], "seq": int(row["seq"])}
    pair = resolve_participants(
        conn, sender_uid=sender_uid, target_uid=target_uid,
        sender=sender, target=target, channel_id=channel_id)
    if pair:
        conv_id = get_or_create_conversation(conn, pair[0], pair[1],
                                             created_by=pair[0])
    else:
        conv_id = get_or_create_legacy_conversation(conn)
    seq = allocate_seq(conn, conv_id, created_at or row["created_at"] or "")
    conn.execute(
        "UPDATE flute_messages SET unified_conv_id = ?, seq = ? WHERE id = ?",
        (conv_id, seq, int(message_id)))
    return {"conversation_id": conv_id, "seq": seq}


def try_mirror_message(conn: sqlite3.Connection, **kwargs) -> "dict | None":
    """`mirror_message` 的**不伤主链路**版本（SAVEPOINT 隔离，失败只告警）。"""
    return _in_savepoint(conn, "unified_msg", lambda: mirror_message(conn, **kwargs))


def try_mirror_account(conn: sqlite3.Connection, uid: str) -> bool:
    return bool(_in_savepoint(conn, "unified_acct", lambda: mirror_account(conn, uid)))


def try_mirror_credential(conn: sqlite3.Connection, uid: str, secret_hash: str,
                          label: str = "") -> bool:
    return bool(_in_savepoint(
        conn, "unified_cred",
        lambda: mirror_credential(conn, uid, secret_hash, label)))


def try_revoke_credentials(conn: sqlite3.Connection, uid: str,
                           cred_type: str = "agent_key") -> int:
    return int(_in_savepoint(
        conn, "unified_revoke",
        lambda: revoke_credentials(conn, uid, cred_type)) or 0)


def try_set_owner(conn: sqlite3.Connection, child_uid: str, parent_uid: str) -> bool:
    return bool(_in_savepoint(
        conn, "unified_owner", lambda: set_owner(conn, child_uid, parent_uid)))


def _in_savepoint(conn: sqlite3.Connection, name: str, fn):
    """在 SAVEPOINT 里跑镜像写：成功 RELEASE，失败 ROLLBACK TO 并告警。

    为什么不是 try/except 裸跑：镜像语句失败时事务里的状态不可预测，裸吞会让
    后续 `commit()` 带着半条镜像落库。SAVEPOINT 让失败**局部化**，主链路（旧表
    写入）不受影响 —— 这是「旧接口行为不得变化」的实现纪律。
    """
    conn.execute(f"SAVEPOINT {name}")
    try:
        result = fn()
    except Exception as exc:                      # noqa: BLE001 - 镜像面绝不外抛
        conn.execute(f"ROLLBACK TO {name}")
        conn.execute(f"RELEASE {name}")
        print(f"[flute][WARN] 统一模型镜像写失败（主链路不受影响）：{exc}",
              file=sys.stderr)
        return None
    conn.execute(f"RELEASE {name}")
    return result


# ══════════════════════════════════════════════════════════════════
#  设备游标（P2 用；本期先给单调写入口，避免后续再改表）
# ══════════════════════════════════════════════════════════════════

def upsert_device_cursor(conn: sqlite3.Connection, device_id: str,
                         conversation_id: str, *, last_seq: "int | None" = None,
                         last_read_seq: "int | None" = None,
                         uid: str = "") -> dict:
    """写设备游标。**只升不降**（游标回退 = 重复投递，客户端不该有此诉求）。

    `uid` 是归属判据：device_id 由客户端自己起名，不同账号撞名时不得共用游标。
    """
    if not device_id or not conversation_id:
        raise ValueError("device_id 与 conversation_id 都不能为空")
    row = conn.execute(
        "SELECT last_seq, last_read_seq FROM device_cursors"
        " WHERE uid = ? AND device_id = ? AND conversation_id = ?",
        (uid, device_id, conversation_id)).fetchone()
    cur_seq = int(row["last_seq"] or 0) if row else 0
    cur_read = int(row["last_read_seq"] or 0) if row else 0
    new_seq = cur_seq if last_seq is None else max(cur_seq, int(last_seq))
    new_read = cur_read if last_read_seq is None else max(cur_read, int(last_read_seq))
    conn.execute(
        "INSERT INTO device_cursors (uid, device_id, conversation_id, last_seq,"
        " last_read_seq, updated_at)"
        " VALUES (?, ?, ?, ?, ?, datetime('now','localtime'))"
        " ON CONFLICT(uid, device_id, conversation_id) DO UPDATE SET"
        "  last_seq = excluded.last_seq, last_read_seq = excluded.last_read_seq,"
        "  updated_at = datetime('now','localtime')",
        (uid, device_id, conversation_id, new_seq, new_read))
    return {"uid": uid, "device_id": device_id, "conversation_id": conversation_id,
            "last_seq": new_seq, "last_read_seq": new_read}


__all__ = [
    "CONVERSATION_PREFIX", "LEGACY_CONVERSATION_ID", "CRED_TYPES", "ACCOUNT_KINDS",
    "UNIFIED_SCHEMA", "MESSAGE_COLUMNS",
    "new_ulid", "new_conversation_id", "is_conversation_id", "sort_participants",
    "ensure_unified_schema", "backfill_accounts", "backfill_credentials",
    "backfill_conversations", "backfill_message_seq", "reconcile_last_seq",
    "mirror_account", "mirror_credential", "revoke_credentials", "set_owner",
    "get_conversation", "get_or_create_conversation",
    "get_or_create_legacy_conversation", "allocate_seq",
    "dm_peer_ids", "resolve_participants", "mirror_message",
    "try_mirror_message", "try_mirror_account", "try_mirror_credential",
    "try_revoke_credentials", "try_set_owner",
    "upsert_device_cursor",
]
