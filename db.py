#!/usr/bin/env python3
"""牧笛数据库 — SQLite 初始化脚本 · Flute Post Database"""

import sqlite3
import os
import json
import hashlib
import sys

# DB path: 独立服务，不依赖 HOME · Independent service, no HOME dependency
# 优先级: FLUTE_DATA_DIR 环境变量 > ~/.shepherd-flute/data > 项目内 data/
_flute_fixed_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
_default_dir = os.path.expanduser("~/.shepherd-flute/data")
if not os.path.exists(_default_dir):
    os.makedirs(_default_dir, exist_ok=True)
DB_DIR = os.environ.get("FLUTE_DATA_DIR", _default_dir)
DB_PATH = os.path.join(DB_DIR, "flute.db")

# ── v4.11 写冲突纪律（并发写不再表现为「连接被拔」）─────────────────────
# 本服务是 **多线程 HTTP**（server.py 的 ThreadingHTTPServer）：每个请求各开
# 一条 sqlite 连接并发写。WAL 只保证「读不挡写、写不挡读」，**写写之间仍要串行**
# （同一时刻只有一个写事务）。排队时长必须显式、可配、可观测：
#   `FLUTE_DB_BUSY_TIMEOUT_MS`（默认 10000）＝ 单个写语句在拿到写锁前**允许排队**
#   的最长时间。排队也拿不到 ⇒ `sqlite3.OperationalError: database is locked`，
#   由 server.py 的写路径兜成 **503**（可判读、可重试），不再沿栈上抛。
# 为什么是 10000，而不是「不设 PRAGMA」时的隐式 5s：写锁的获取**不公平**（所有
# 等待者同时醒来重抢，没有队列），于是**尾延迟**远大于平均值 —— 实测（2 vCPU、
# 60 线程 × 100 次 register+send、accept 队列已放宽）：
#     窗口  5s ⇒ 两轮里各出现 1 / 2 次 `database is locked`（每轮各带连接被拔）
#     窗口 10s ⇒ 两轮**零**冲突、零连接层异常
# ⇒ 隐式 5s 在真实并发下会被尾延迟击穿。10s 覆盖实测尾部，并留一个旋钮可调
#   （置 `FLUTE_DB_BUSY_TIMEOUT_MS=0` = 「不排队、立刻失败」的旧形态）。
DB_BUSY_TIMEOUT_MS = int(os.environ.get("FLUTE_DB_BUSY_TIMEOUT_MS", "10000"))


def _out(line: str) -> None:
    """stdout 日志出口（与 server.py 的 `_ws_out()` 同一纪律）：**一行 = 一笔 write**。

    本模块只在**启动期单线程**打一行（`init_db()`），不存在并发插入；统一出口
    是为了让「日志行不撕裂」这条纪律**没有例外** —— 全仓 stdout 写路径口径一致。
    """
    sys.stdout.write(line.rstrip("\n") + "\n")
    sys.stdout.flush()


def _connect(path: "str | None" = None, **kwargs) -> sqlite3.Connection:
    """唯一连接口：WAL ＋ **显式** busy_timeout。

    所有连接都必须从这里出（`get_connection()` / `ensure_schema()` /
    `seed_channels()`）—— 写冲突的排队时长只在一处声明。
    """
    # 默认路径在**运行时**取 `DB_PATH`：迁移脚本会把它指到 `--db` 指定的库
    conn = sqlite3.connect(path or DB_PATH, timeout=max(0.0, DB_BUSY_TIMEOUT_MS / 1000.0), **kwargs)
    # PRAGMA 不接受参数绑定；本值来自 int()，不构成注入面。
    conn.execute(f"PRAGMA busy_timeout = {DB_BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA journal_mode=WAL")
    # 统一通信模型（P0）要求外键真的生效：`device_cursors` 用
    # `ON DELETE CASCADE` 挂到 `conversations`，否则删会话会留孤儿游标。
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

SCHEMA = """
-- 存量目录（legacy）：`agent_id` 仍是消息/连接/队列的键。
-- v5.0 身份重构后它退化成「传输面目录」—— 账号与 uid 在 agent_accounts（见 accounts.py）。
-- 🔴 display_name 不再 UNIQUE：两台机器都叫「牧羊人」是正常情况（真源 §五）；
--    老库去掉这条约束要走 `_migrate_agents_table()` 重建表（SQLite 不能 DROP CONSTRAINT）。
CREATE TABLE IF NOT EXISTS flute_agents (
    agent_id     TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    framework    TEXT,
    flute_token  TEXT NOT NULL UNIQUE,
    created_at   TEXT DEFAULT (datetime('now','localtime'))
);

CREATE TABLE IF NOT EXISTS flute_connections (
    agent_id     TEXT PRIMARY KEY,
    connected_at TEXT DEFAULT (datetime('now','localtime'))
);

CREATE TABLE IF NOT EXISTS flute_channels (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT,
    created_by  TEXT NOT NULL,
    created_at  TEXT DEFAULT (datetime('now','localtime'))
);

CREATE TABLE IF NOT EXISTS flute_members (
    channel_id  TEXT NOT NULL,
    agent_id    TEXT NOT NULL,
    role        TEXT DEFAULT 'member',
    joined_at   TEXT DEFAULT (datetime('now','localtime')),
    PRIMARY KEY (channel_id, agent_id)
);

CREATE TABLE IF NOT EXISTS flute_tokens (
    token        TEXT PRIMARY KEY,
    agent_id     TEXT NOT NULL,
    display_name TEXT NOT NULL,
    created_at   TEXT DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS flute_messages (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id      TEXT NOT NULL,
    sender          TEXT NOT NULL,
    content         TEXT NOT NULL,
    msg_type        TEXT DEFAULT 'text',
    story_id        TEXT,
    -- v4.7: pending（待投）/ delivered（已送达）/ replayed（补投过）/ expired（超补投时效，已归档）
    delivery_status TEXT DEFAULT 'pending',
    to_name         TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    origin          TEXT DEFAULT '',
    -- v5.0 身份：发送方/收件方的 uid（不可变地址）。
    -- 🔴 旧列 sender / to_name **保留不删**，过渡期双写；历史消息不回填（真源 §八）。
    sender_uid      TEXT DEFAULT '',
    target_uid      TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_flute_messages_channel
    ON flute_messages(channel_id, id);

CREATE INDEX IF NOT EXISTS idx_flute_messages_story
    ON flute_messages(story_id) WHERE story_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_flute_messages_status
    ON flute_messages(delivery_status, id);

CREATE INDEX IF NOT EXISTS idx_flute_messages_conv
    ON flute_messages(conversation_id);

CREATE INDEX IF NOT EXISTS idx_flute_members_agent
    ON flute_members(agent_id);

CREATE TABLE IF NOT EXISTS flute_conversations (
    conversation_id TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL,
    msg_type        TEXT NOT NULL,
    initiator       TEXT NOT NULL,
    round_count     INTEGER DEFAULT 0,
    query_replied   INTEGER DEFAULT 0,
    feedback_count  INTEGER DEFAULT 0,
    last_type       TEXT DEFAULT '',
    closed_at       TEXT DEFAULT '',
    closed_type     TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime')),
    updated_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_conv_channel
    ON flute_conversations(channel_id, initiator);

-- v4.4: 适配器协商记录（协议指纹 / 客户端声明的类型集 / 协议状态）
-- 一行 = 一个 agent 最近一次连接所声明的适配器能力
--   claims_active = 1 表示「本次连接已握手」，此时 claimed_types 才可作投递预检依据
--   undeliverable = {msg_type: 条数} —— 「该类型该客户端不支持」的记账
CREATE TABLE IF NOT EXISTS flute_adapters (
    agent_id             TEXT PRIMARY KEY,
    adapter_name         TEXT DEFAULT '',
    adapter_version      TEXT DEFAULT '',
    protocol_version     TEXT DEFAULT '',
    contract_fingerprint TEXT DEFAULT '',
    claimed_types        TEXT DEFAULT '[]',
    claims_active        INTEGER DEFAULT 0,
    status               TEXT DEFAULT 'unnegotiated',
    change_class         TEXT DEFAULT '',
    missing_types        TEXT DEFAULT '[]',
    extra_types          TEXT DEFAULT '[]',
    responsibility       TEXT DEFAULT '',
    fix_hint             TEXT DEFAULT '',
    undeliverable        TEXT DEFAULT '{}',
    negotiated_at        TEXT,
    updated_at           TEXT DEFAULT (datetime('now','localtime'))
);
-- v4.4: 归属校验审计（设计 §L1 —— 「不属于我在办的任务 ⇒ 拒绝 + 审计」）
-- 一行 = 一次被归属校验拦下的消息。**不存正文**，只存内容摘要，避免把
-- 会话内容带进审计面；原因码是机器可读的，reason 是写给发送方模型看的话。
CREATE TABLE IF NOT EXISTS flute_ownership_audit (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    reason_code     TEXT NOT NULL,
    reason          TEXT DEFAULT '',
    mode            TEXT DEFAULT 'enforce',
    msg_type        TEXT DEFAULT '',
    sender          TEXT DEFAULT '',
    recipient       TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    story_id        TEXT DEFAULT '',
    parent_task_id  TEXT DEFAULT '',
    content_digest  TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_ownership_audit_code
    ON flute_ownership_audit(reason_code, id);

CREATE INDEX IF NOT EXISTS idx_ownership_audit_sender
    ON flute_ownership_audit(sender, id);
-- v4.5: 会话收敛审计（终态拒绝 / 未知类型拒绝 / 重复投递去重）
-- 一行 = 一次「协议层拦下或去重」的消息。**不存正文**，只存内容摘要；
--   reason_code: terminal_conversation | unknown_type | duplicate_message
--   decision:    refused（拦下）| deduplicated（只处理一次）| observed（灰度只观察）
CREATE TABLE IF NOT EXISTS flute_convergence_audit (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    reason_code     TEXT NOT NULL,
    reason          TEXT DEFAULT '',
    mode            TEXT DEFAULT 'enforce',
    decision        TEXT DEFAULT 'refused',
    msg_type        TEXT DEFAULT '',
    sender          TEXT DEFAULT '',
    recipient       TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    last_type       TEXT DEFAULT '',
    idem_digest     TEXT DEFAULT '',
    content_digest  TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_convergence_audit_code
    ON flute_convergence_audit(reason_code, id);

CREATE INDEX IF NOT EXISTS idx_convergence_audit_sender
    ON flute_convergence_audit(sender, id);

-- v4.5: 幂等账本 —— 发送方幂等键 ⇒ 首次落库的那条消息
--   idem_key = sha256(sender + NUL + msg_id)：键本身也不落原值，保持一致的内容纪律
CREATE TABLE IF NOT EXISTS flute_idempotency (
    idem_key        TEXT PRIMARY KEY,
    sender          TEXT NOT NULL,
    msg_id          TEXT NOT NULL,
    message_id      INTEGER NOT NULL,
    conversation_id TEXT DEFAULT '',
    msg_type        TEXT DEFAULT '',
    created_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_idempotency_sender
    ON flute_idempotency(sender, created_at);

-- v4.6: 连接层可靠性告警（P0 连接可用性 / 设计依据 docs/design/message-reliability.md 附录）
-- 一行 = 一次「连接层异常」告警，用于把「静默丢弃」变成可对账事件。
--   level: ERROR（投递受影响）/ WARN
--   event: no_connection（投递时无活动连接，消息保留待投）
--        | push_failed（推送中途连接断，消息保留待投）
--        | queue_full（常驻队列已满，消息保留待投）
--        | connection_reaped（服务端判定连接已死并回收）
--        | pending_backlog（v4.7 F6：待投堆积 —— 滞留 > 30min 或 条数 > 5）
--        | write_conflict（v4.11：写锁排队超时，本次写**未落库**，已回 503）
-- 纪律：不存正文，只存 msg_id 与短摘要。
CREATE TABLE IF NOT EXISTS flute_connection_alerts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    level       TEXT DEFAULT 'ERROR',
    event       TEXT NOT NULL,
    agent_id    TEXT DEFAULT '',
    msg_id      INTEGER,
    detail      TEXT DEFAULT '',
    created_at  TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_connection_alerts_event
    ON flute_connection_alerts(event, id);

CREATE INDEX IF NOT EXISTS idx_connection_alerts_agent
    ON flute_connection_alerts(agent_id, id);

-- v5.3: 附件（设计真源 `牧笛网页端-附件能力设计方案.md` §四）
-- 库里只存**元信息 + 相对路径**，字节落 `{DB_DIR}/files/YYYYMM/{file_id}`。
-- 🔴 磁盘名一律 `file_id`、不用原名：上传体里的文件名可以带 `../`，但它永远不进
--    路径（路径穿越在这一层不可能发生）。`name` 只用于展示 / Content-Disposition。
-- 🔴 `owner_uid` 是「发送时能引用谁的文件」的唯一判据：只能引用自己上传的附件。
CREATE TABLE IF NOT EXISTS files (
    file_id    TEXT PRIMARY KEY,
    owner_uid  TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',
    mime       TEXT NOT NULL DEFAULT '',
    size       INTEGER NOT NULL DEFAULT 0,
    sha256     TEXT NOT NULL DEFAULT '',
    rel_path   TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_files_owner
    ON files(owner_uid, created_at);
"""

DEFAULT_CHANNELS = [
    # v2.2: Public channels removed. Only point-to-point communication.
]


def ensure_schema():
    """Initialize database schema if not exists + migrate existing tables."""
    os.makedirs(DB_DIR, exist_ok=True)
    conn = _connect()
    conn.executescript(SCHEMA)
    # Migration: add feedback_count / last_type columns to existing tables
    # (CREATE TABLE IF NOT EXISTS won't alter an existing table).
    _migrate_conversations(conn)
    # Migration: add origin column to flute_messages (human-A2A closed loop).
    _migrate_messages(conn)
    # v5.0 身份重构：a) 老库去掉 display_name UNIQUE（重建表）
    #                  b) 建身份四表 + 存量 agent_id 全量登记别名（幂等）
    _migrate_agents_table(conn)
    _ensure_identity_tables(conn)
    # 统一通信模型（P0）：accounts / credentials / conversations / messages.seq /
    # device_cursors。幂等，且只做加法 —— 旧列与旧接口行为都不动。
    _ensure_unified_model(conn)
    # 统一收发（P1）：msg_id / meta / credentials.expires_at / receipts（幂等）
    _ensure_unified_messages(conn)
    # 多设备投递（P2）：pending_deliveries 离线持久队列（幂等）
    _ensure_unified_delivery(conn)
    # 表情回应（设计 §七）：独立表 `message_reactions`，与消息同库、只做加法
    _ensure_reactions(conn)
    # 授权对象（设计 approval.md §11.1）：独立表 `approvals`，不写 flute_messages、不占 seq
    _ensure_approvals(conn)
    # 一次性注册邀请（issue #14）：独立表 `invites`，只存 sha256（明文只回一次）
    _ensure_invites(conn)
    conn.commit()
    conn.close()


def _migrate_conversations(conn):
    """Add missing columns to flute_conversations (v4.1 state machine)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(flute_conversations)").fetchall()}
    if "feedback_count" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN feedback_count INTEGER DEFAULT 0")
    if "last_type" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN last_type TEXT DEFAULT ''")
    # v4.5 会话收敛：关闭时刻与关闭类型（终态一旦成立即持久留痕）
    if "closed_at" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN closed_at TEXT DEFAULT ''")
    if "closed_type" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN closed_type TEXT DEFAULT ''")


def _migrate_messages(conn):
    """Add missing columns to flute_messages (origin — return-to-origin closed loop)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(flute_messages)").fetchall()}
    if "origin" not in cols:
        conn.execute("ALTER TABLE flute_messages ADD COLUMN origin TEXT DEFAULT ''")
    # v5.0 身份：uid 双写列（旧列保留不删；历史消息不回填）
    if "sender_uid" not in cols:
        conn.execute("ALTER TABLE flute_messages ADD COLUMN sender_uid TEXT DEFAULT ''")
    if "target_uid" not in cols:
        conn.execute("ALTER TABLE flute_messages ADD COLUMN target_uid TEXT DEFAULT ''")
    # 索引必须在列存在之后建：老库先 ALTER 才有 target_uid
    conn.execute("CREATE INDEX IF NOT EXISTS idx_flute_messages_target_uid"
                 " ON flute_messages(target_uid)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_flute_messages_sender_uid"
                 " ON flute_messages(sender_uid)")


def _unique_index_columns(conn, table: str) -> list[tuple[str, ...]]:
    """列出某表上所有 UNIQUE 索引覆盖的列组合（含 SQLite 的自动索引）。"""
    combos = []
    for idx in conn.execute(f"PRAGMA index_list('{table}')").fetchall():
        # index_list: seq, name, unique, origin, partial
        if not idx[2]:
            continue
        cols = [r[2] for r in conn.execute(f"PRAGMA index_info('{idx[1]}')").fetchall()]
        combos.append(tuple(cols))
    return combos


def _migrate_agents_table(conn):
    """去掉 `flute_agents.display_name` 的 UNIQUE（真源 §五：允许重名）。

    SQLite 不支持 `ALTER TABLE ... DROP CONSTRAINT` ⇒ 只能**重建表**：
    `CREATE TABLE new → INSERT SELECT → DROP → RENAME`。幂等判据是「UNIQUE 索引是否
    还覆盖 display_name」—— 已经是新形状就直接返回，连跑两次结果一致。
    """
    if ("display_name",) not in _unique_index_columns(conn, "flute_agents"):
        return
    conn.executescript("""
        BEGIN;
        CREATE TABLE flute_agents_new (
            agent_id     TEXT PRIMARY KEY,
            display_name TEXT NOT NULL,
            framework    TEXT,
            flute_token  TEXT NOT NULL UNIQUE,
            created_at   TEXT DEFAULT (datetime('now','localtime'))
        );
        INSERT INTO flute_agents_new (agent_id, display_name, framework, flute_token, created_at)
            SELECT agent_id, display_name, framework, flute_token, created_at FROM flute_agents;
        DROP TABLE flute_agents;
        ALTER TABLE flute_agents_new RENAME TO flute_agents;
        COMMIT;
    """)
    _out("[flute] migrate: flute_agents 已重建（display_name UNIQUE 已移除 — 允许重名）")


def _ensure_identity_tables(conn):
    """身份四表 + 存量 backfill（实现只在 accounts.py 一处，这里只调用）。

    延迟导入：`accounts` 的运行时读写要 `db.get_connection()`，模块级互导会成环。
    """
    import accounts
    conn.row_factory = sqlite3.Row          # accounts 侧按列名取值
    report = accounts.ensure_identity_schema(conn)
    if report.get("backfilled_accounts"):
        _out(f"[flute] migrate: {report['backfilled_accounts']} 个存量 agent_id 已登记"
             " uid + 别名")


def _ensure_unified_model(conn):
    """统一通信模型（账号 / 凭据 / 会话 / 消息 seq / 设备游标）建表 + 迁移。

    实现全在 `unified_model`（本模块只负责在启动期调一次）；同样延迟导入，
    因为 `unified_model` 的迁移会反过来用 `accounts.resolve` 解析参与者。
    """
    import unified_model
    conn.row_factory = sqlite3.Row
    report = unified_model.ensure_unified_schema(conn)
    if report.get("accounts_migrated"):
        _out(f"[flute] migrate: {report['accounts_migrated']} 个账号已进入 accounts"
             "（kind='agent'）")
    if report.get("credentials_migrated"):
        _out(f"[flute] migrate: {report['credentials_migrated']} 把凭据已进入"
             " credentials（只存哈希）")
    if report.get("conversations_created"):
        _out(f"[flute] migrate: {report['conversations_created']} 条一对一 会话已建立")
    if report.get("messages_sequenced"):
        _out(f"[flute] migrate: {report['messages_sequenced']} 条消息已分配会话内 seq")


def _ensure_unified_messages(conn):
    """统一收发（P1）的表与加法列：`msg_id` / `meta` / `credentials.expires_at` /
    `receipts`。实现只在 `unified_messages` 一处，这里只负责启动期调一次。"""
    import unified_messages
    conn.row_factory = sqlite3.Row
    report = unified_messages.ensure_api_schema(conn)
    if report.get("columns_added"):
        _out(f"[flute] migrate: 统一收发表结构已就绪（{report['columns_added']} 个加法列）")


def _ensure_unified_delivery(conn):
    """多设备投递（P2）：`pending_deliveries` 离线持久队列（幂等）。

    实现只在 `unified_delivery` 一处；顺手清掉指向已删消息的孤儿队列行
    （否则重启后补发会对着一条不存在的消息空转）。
    """
    import unified_delivery
    conn.row_factory = sqlite3.Row
    report = unified_delivery.ensure_delivery_schema(conn)
    if report.get("orphans_pruned"):
        _out(f"[flute] migrate: {report['orphans_pruned']} 条孤儿待投队列行已清理")


def _ensure_reactions(conn):
    """表情回应（设计 §七）：独立表 `message_reactions`（幂等，只做加法）。

    与 `flute_messages` 同库、同事务模型；**不动**消息表、不占 `seq`。
    """
    import reactions
    conn.row_factory = sqlite3.Row
    reactions.ensure_schema(conn)


def _ensure_approvals(conn):
    """授权对象（设计 approval.md §11.1）：独立表 `approvals`（幂等，只做加法）。

    与 `flute_messages` 同库；**不动**消息表、不占 `seq`、不进 A2A 状态机 ——
    授权是「可以，但需要人确认」，事实在表里，过程在 `events.db`。
    """
    import approvals
    conn.row_factory = sqlite3.Row
    approvals.ensure_schema(conn)


def _ensure_invites(conn):
    """一次性注册邀请（issue #14）：独立表 `invites`（幂等，只做加法）。

    实现只在 `invites` 一处；库里只存 sha256，明文只在签发响应里出现一次。
    """
    import invites
    conn.row_factory = sqlite3.Row
    invites.ensure_schema(conn)


def seed_channels():
    """Create default channels if they don't exist."""
    conn = _connect()
    for ch in DEFAULT_CHANNELS:
        existing = conn.execute(
            "SELECT id FROM flute_channels WHERE id = ?", (ch["id"],)
        ).fetchone()
        if not existing:
            conn.execute(
                "INSERT INTO flute_channels (id, name, description, created_by) VALUES (?, ?, ?, ?)",
                (ch["id"], ch["name"], ch["description"], ch["created_by"])
            )
    conn.commit()
    conn.close()


def init_db():
    """Full initialization: schema + seed data."""
    ensure_schema()
    seed_channels()
    _out(f"[flute] Database initialized: {DB_PATH}")


def get_connection():
    """Get a WAL-mode connection（＋ 显式 busy_timeout，见 `_connect()`）。"""
    conn = _connect()
    conn.row_factory = sqlite3.Row
    return conn


# ── v4.4: 适配器协商记录读写 ──────────────────────────────────
# 协议协商的持久化面（协议真源见 spec/protocol.yaml）。
# 所有函数都可复用调用方的连接（conn=...），避免热点路径上多开连接。

def _adapter_row_to_dict(row) -> dict | None:
    if row is None:
        return None
    d = dict(row)
    for key in ("claimed_types", "missing_types", "extra_types"):
        try:
            d[key] = json.loads(d.get(key) or "[]")
        except (json.JSONDecodeError, TypeError):
            d[key] = []
    try:
        d["undeliverable"] = json.loads(d.get("undeliverable") or "{}")
    except (json.JSONDecodeError, TypeError):
        d["undeliverable"] = {}
    d["claims_active"] = bool(d.get("claims_active"))
    return d


def begin_adapter_connection(agent_id: str, conn=None) -> None:
    """连接建立时调用：本次连接尚未协商。

    若该 agent 从无记录 → 落一行 status='unnegotiated'（设计「老客户端不得报错，
    但服务端要记录未协商状态」）。已有记录 → 只把 claims_active 归零（能力声明
    属于「一次连接」，不沿用上一次的行；历史声明仍保留供运维查看）。
    """
    own = conn is None
    conn = conn or get_connection()
    row = conn.execute("SELECT agent_id FROM flute_adapters WHERE agent_id = ?", (agent_id,)).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO flute_adapters (agent_id, status, claims_active, updated_at) "
            "VALUES (?, 'unnegotiated', 0, datetime('now','localtime'))",
            (agent_id,),
        )
    else:
        conn.execute(
            "UPDATE flute_adapters SET claims_active = 0, status = 'unnegotiated', "
            "updated_at = datetime('now','localtime') WHERE agent_id = ?",
            (agent_id,),
        )
    conn.commit()
    if own:
        conn.close()


def record_adapter_negotiation(agent_id: str, *, adapter_name="", adapter_version="",
                               protocol_version="", contract_fingerprint="",
                               claimed_types=None, status="ok", change_class="",
                               missing_types=None, extra_types=None,
                               responsibility="", fix_hint="", covers=None, conn=None) -> None:
    """握手成功后落库（含差集与定级结果）。

    ``covers`` = 该客户端**实际覆盖**的类型集（声明主名即覆盖其别名，见
    协议真源的 ``covered_types``）。账目收敛按它判定，不按 ``claimed_types`` 字面量：
    否则「声明 deliver」的客户端（按真源也认 done）永远划不掉 done 那笔账 ——
    与握手差集（``missing_types`` 为空）自相矛盾。调用方传协议真源算出的覆盖集。
    """
    own = conn is None
    conn = conn or get_connection()
    existing = _adapter_row_to_dict(
        conn.execute("SELECT * FROM flute_adapters WHERE agent_id = ?", (agent_id,)).fetchone()
    )
    missing = sorted(missing_types or [])
    # 记账收敛：客户端已声明支持的类型，从「投递不了」的账上划掉
    supported = set(claimed_types or []) if covers is None else set(covers)
    undeliverable = dict((existing or {}).get("undeliverable") or {})
    for t in list(undeliverable):
        if t in supported:
            undeliverable.pop(t)
    conn.execute(
        "INSERT INTO flute_adapters (agent_id, adapter_name, adapter_version, protocol_version,"
        " contract_fingerprint, claimed_types, claims_active, status, change_class,"
        " missing_types, extra_types, responsibility, fix_hint, undeliverable,"
        " negotiated_at, updated_at)"
        " VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?,"
        " datetime('now','localtime'), datetime('now','localtime'))"
        " ON CONFLICT(agent_id) DO UPDATE SET"
        "  adapter_name=excluded.adapter_name, adapter_version=excluded.adapter_version,"
        "  protocol_version=excluded.protocol_version,"
        "  contract_fingerprint=excluded.contract_fingerprint,"
        "  claimed_types=excluded.claimed_types, claims_active=1, status=excluded.status,"
        "  change_class=excluded.change_class, missing_types=excluded.missing_types,"
        "  extra_types=excluded.extra_types, responsibility=excluded.responsibility,"
        "  fix_hint=excluded.fix_hint, undeliverable=excluded.undeliverable,"
        "  negotiated_at=datetime('now','localtime'),"
        "  updated_at=datetime('now','localtime')",
        (agent_id, adapter_name, adapter_version, protocol_version, contract_fingerprint,
         json.dumps(sorted(claimed_types or []), ensure_ascii=False), status, change_class,
         json.dumps(missing, ensure_ascii=False),
         json.dumps(sorted(extra_types or []), ensure_ascii=False),
         responsibility, fix_hint, json.dumps(undeliverable, ensure_ascii=False)),
    )
    conn.commit()
    if own:
        conn.close()


def get_adapter_state(agent_id: str, conn=None) -> dict | None:
    own = conn is None
    conn = conn or get_connection()
    row = conn.execute("SELECT * FROM flute_adapters WHERE agent_id = ?", (agent_id,)).fetchone()
    if own:
        conn.close()
    return _adapter_row_to_dict(row)


def list_adapter_states(conn=None) -> dict:
    own = conn is None
    conn = conn or get_connection()
    rows = conn.execute("SELECT * FROM flute_adapters").fetchall()
    if own:
        conn.close()
    return {r["agent_id"]: _adapter_row_to_dict(r) for r in rows}


def record_undeliverable(agent_id: str, msg_type: str, conn=None) -> dict:
    """「该类型该客户端不支持」记一笔（宽容投递但仍记账）。"""
    own = conn is None
    conn = conn or get_connection()
    row = _adapter_row_to_dict(
        conn.execute("SELECT undeliverable FROM flute_adapters WHERE agent_id = ?", (agent_id,)).fetchone()
    )
    counts = dict((row or {}).get("undeliverable") or {})
    counts[msg_type] = int(counts.get(msg_type, 0)) + 1
    if row is None:
        conn.execute(
            "INSERT INTO flute_adapters (agent_id, status, claims_active, undeliverable, updated_at)"
            " VALUES (?, 'unnegotiated', 0, ?, datetime('now','localtime'))",
            (agent_id, json.dumps(counts, ensure_ascii=False)),
        )
    else:
        conn.execute(
            "UPDATE flute_adapters SET undeliverable = ?, updated_at = datetime('now','localtime')"
            " WHERE agent_id = ?",
            (json.dumps(counts, ensure_ascii=False), agent_id),
        )
    conn.commit()
    if own:
        conn.close()
    return counts


# ── v4.4: 归属校验审计读写 ────────────────────────────────────────
# 设计 §L1：收信方「不属于我在办的那一条任务」⇒ **拒绝 + 审计**（不处理、不回话）。
# 拒绝发生在投递之前，所以接收方根本收不到 —— 收不到 = 不可能回话。
# 审计表是这条规则的**唯一可见面**（谁被拦了、为什么），因此必须写全原因。

def content_digest(content: str) -> str:
    """内容摘要（sha256 前 16 位 + 长度）—— 审计不落正文。"""
    raw = (content or "").encode("utf-8")
    return f"{hashlib.sha256(raw).hexdigest()[:16]}:{len(raw)}"


def record_ownership_rejection(*, reason_code: str, reason: str = "",
                               mode: str = "enforce", msg_type: str = "",
                               sender: str = "", recipient: str = "",
                               conversation_id: str = "", story_id: str = "",
                               parent_task_id: str = "", content: str = "",
                               conn=None) -> int:
    """记一笔「归属校验拒绝」。返回审计行 id。

    ``mode='observe'`` 时也记账（灰度期只观察不拦截），所以 mode 本身也是
    审计字段 —— 事后能分清「这条是被拦下的」还是「只是被观察到的」。
    """
    own = conn is None
    conn = conn or get_connection()
    cur = conn.execute(
        "INSERT INTO flute_ownership_audit (reason_code, reason, mode, msg_type,"
        " sender, recipient, conversation_id, story_id, parent_task_id, content_digest)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (reason_code, reason, mode, msg_type, sender, recipient,
         conversation_id, story_id, str(parent_task_id or ""), content_digest(content)),
    )
    conn.commit()
    row_id = cur.lastrowid
    if own:
        conn.close()
    return int(row_id or 0)


def list_ownership_audit(limit: int = 50, reason_code: str = "", conn=None) -> list:
    """最近的归属校验拒绝记录（新的在前）。"""
    own = conn is None
    conn = conn or get_connection()
    sql = ("SELECT id, reason_code, reason, mode, msg_type, sender, recipient,"
           " conversation_id, story_id, parent_task_id, content_digest, created_at"
           " FROM flute_ownership_audit")
    params: list = []
    if reason_code:
        sql += " WHERE reason_code = ?"
        params.append(reason_code)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(max(1, min(int(limit or 50), 500)))
    rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    if own:
        conn.close()
    return rows


# ── v4.5: 会话收敛审计 + 幂等账本读写 ─────────────────────────────
# 设计 §L3：生命周期 `发起 → 执行 → 交付 → 关闭`，`deliver` / `answer` 是终态；
# 同 `msg_id` 不重复处理。三道门（终态 / 幂等 / 类型对齐）的**唯一可见面**
# 就是这张审计表 —— 拦了几次、去重了几次、为什么，都要能事后回答。

def idempotency_digest(sender: str, msg_id: str) -> str:
    """幂等键摘要：sha256(sender \\x00 msg_id)。

    键本身也不落原值（与正文摘要同一纪律）；分隔符用 NUL 避免
    `sender="a", msg_id="b:c"` 与 `sender="a:b", msg_id="c"` 撞键。
    """
    raw = f"{sender or ''}\x00{msg_id or ''}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def record_convergence_audit(*, reason_code: str, reason: str = "",
                             mode: str = "enforce", decision: str = "refused",
                             msg_type: str = "", sender: str = "",
                             recipient: str = "", conversation_id: str = "",
                             last_type: str = "", idem_digest: str = "",
                             content: str = "", conn=None) -> int:
    """记一笔「会话收敛」事件（拦下 / 去重 / 观察）。返回审计行 id。"""
    own = conn is None
    conn = conn or get_connection()
    cur = conn.execute(
        "INSERT INTO flute_convergence_audit (reason_code, reason, mode, decision,"
        " msg_type, sender, recipient, conversation_id, last_type, idem_digest,"
        " content_digest) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (reason_code, reason, mode, decision, msg_type, sender, recipient,
         conversation_id, last_type, idem_digest, content_digest(content)),
    )
    conn.commit()
    row_id = cur.lastrowid
    if own:
        conn.close()
    return int(row_id or 0)


def list_convergence_audit(limit: int = 50, reason_code: str = "", conn=None) -> list:
    """最近的会话收敛记录（新的在前）。"""
    own = conn is None
    conn = conn or get_connection()
    sql = ("SELECT id, reason_code, reason, mode, decision, msg_type, sender,"
           " recipient, conversation_id, last_type, idem_digest, content_digest,"
           " created_at FROM flute_convergence_audit")
    params: list = []
    if reason_code:
        sql += " WHERE reason_code = ?"
        params.append(reason_code)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(max(1, min(int(limit or 50), 500)))
    rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    if own:
        conn.close()
    return rows


def lookup_idempotency(idem_key: str, conn=None):
    """幂等账本查询：返回首次落库的那条消息记录（dict）或 None。"""
    own = conn is None
    conn = conn or get_connection()
    row = conn.execute(
        "SELECT idem_key, sender, msg_id, message_id, conversation_id, msg_type,"
        " created_at FROM flute_idempotency WHERE idem_key = ?", (idem_key,),
    ).fetchone()
    if own:
        conn.close()
    return dict(row) if row else None


def record_idempotency(*, idem_key: str, sender: str, msg_id: str,
                       message_id: int, conversation_id: str = "",
                       msg_type: str = "", conn=None) -> bool:
    """写入幂等账本。返回 True = 本次是首投（写成功），False = 已被别的请求抢先。"""
    own = conn is None
    conn = conn or get_connection()
    cur = conn.execute(
        "INSERT OR IGNORE INTO flute_idempotency (idem_key, sender, msg_id, message_id,"
        " conversation_id, msg_type) VALUES (?, ?, ?, ?, ?, ?)",
        (idem_key, sender, msg_id, int(message_id), conversation_id, msg_type),
    )
    conn.commit()
    inserted = cur.rowcount > 0
    if own:
        conn.close()
    return inserted


def record_connection_alert(*, event: str, agent_id: str = "", detail: str = "",
                            msg_id=None, level: str = "ERROR", conn=None) -> int:
    """v4.6 连接层告警落库（返回自增 id；失败不抛，绝不因告警写库弄死投递线程）。

    设计依据 docs/design/message-reliability.md 附录 F2：
    推送失败**不得静默丢弃** —— 保留待投（DB 仍为 pending）＋ 告警留痕。
    """
    own = conn is None
    try:
        conn = conn or get_connection()
        cur = conn.execute(
            "INSERT INTO flute_connection_alerts (level, event, agent_id, msg_id, detail)"
            " VALUES (?, ?, ?, ?, ?)",
            (level, event, agent_id, (int(msg_id) if msg_id is not None else None),
             (detail or "")[:500]),
        )
        conn.commit()
        row_id = cur.lastrowid
        if own:
            conn.close()
        return int(row_id or 0)
    except Exception:  # pragma: no cover - 告警写库失败不得影响主链路
        if own and conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        return 0


def list_connection_alerts(limit: int = 50, event: str = "", agent_id: str = "",
                           conn=None) -> list:
    """最近的连接层告警（新的在前）。"""
    own = conn is None
    conn = conn or get_connection()
    sql = ("SELECT id, level, event, agent_id, msg_id, detail, created_at"
           " FROM flute_connection_alerts")
    where, params = [], []
    if event:
        where.append("event = ?")
        params.append(event)
    if agent_id:
        where.append("agent_id = ?")
        params.append(agent_id)
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(max(1, min(int(limit or 50), 500)))
    rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    if own:
        conn.close()
    return rows


def mark_conversation_closed(conversation_id: str, closed_type: str, conn=None) -> None:
    """终态落痕：记录关闭类型与时刻（终态一旦成立就不再是普通状态）。"""
    own = conn is None
    conn = conn or get_connection()
    conn.execute(
        "UPDATE flute_conversations SET closed_at = datetime('now','localtime'),"
        " closed_type = ?, updated_at = datetime('now','localtime')"
        " WHERE conversation_id = ? AND COALESCE(closed_at, '') = ''",
        (closed_type, conversation_id),
    )
    conn.commit()
    if own:
        conn.close()


if __name__ == "__main__":
    init_db()
