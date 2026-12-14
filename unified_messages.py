#!/usr/bin/env python3
"""统一收发接口 · Unified messaging API（P1）

真源：Obsidian「牧笛统一通信模型 v0.1」§5 / §7 / §8 / §9（P1 统一收发）。

一句话：**人、agent 用同一个 `POST /api/v1/messages`**，一条消息 = 一条会话内
带 seq 的行；旧接口（`/messages/to`、`/channels/*`）在适配层里保留全部既有门禁，
但**落库与 seq 分配走这里同一段代码**（`insert_message`）—— 这是「不会分叉成两套
代码」的落地形态。

四条纪律（真源 §1 / §7 / §8）：

1. **发送者只从凭据来**。本模块的 `send_message` 只接受已解析好的
   `sender_uid`；body 里的 `sender` / `from` 在调用方就被丢弃。
2. **收件方只按 uid / handle 解析**（外加精确匹配的别名）。**不查 display_name**：
   重名时猜一个就是身份可伪造。查不到 ⇒ 404。
3. **seq 由服务端在写事务里分配**。`insert_message` / `send_message` 的调用方必须
   处在 `BEGIN IMMEDIATE` 事务里（或至少处在写事务中）—— 「读 last_seq + 写
   last_seq」不可分，分开就会重号。
4. **幂等键是客户端给的 msg_id**。客户端 ULID；重复提交返回**同一条**（`200`），
   库里只有一行。服务端按 msg_id 去重，客户端按 (conversation_id, seq) 去重。

与 P0 的分工：表结构、账号/凭据迁移、`conversations`/`seq` 的语义都在
`unified_model`；本模块只补 P1 需要的加法列（`msg_id` / `meta` /
`credentials.expires_at`）与回执表，然后在此基础上做收发。
"""

import json
import os
import re
import sqlite3

import identity
import reactions
import unified_delivery
import unified_model


def _spec():
    """协议真源（`spec/protocol.yaml`）—— 类型别名与缺省类型只在真源里定义一份。"""
    import protocol_spec
    return protocol_spec.get_spec()


#: 客户端 msg_id 形状：ULID（26 位）为主，也容忍 uuid4 / 自定义短 id。
#: 只禁止空白与路径敏感字符 —— 它是幂等键，不是地址，不猜语义。
MSG_ID_PATTERN = re.compile(r"^[0-9A-Za-z_-]{8,128}$")

#: 回执状态（设计 §4：delivered 设备级 / read 账号级；P1 只有账号级）
RECEIPT_STATES = ("delivered", "read")

#: 必须带 `meta.reply_to` 的类型（设计 §12「agent 回包不带 reply_to 会串会话」）
REPLY_REQUIRED_TYPES = ("reply", "feedback", "deliver")

#: `GET .../messages` 分页
DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 200

#: device_key 默认有效期（设计 §2：30 天）
DEVICE_KEY_TTL_DAYS = 30


# ══════════════════════════════════════════════════════════════════
#  错误：HTTP 状态由异常携带（server 只负责翻译，不重复判定）
# ══════════════════════════════════════════════════════════════════

class MessageApiError(Exception):
    """统一接口的可判读失败：`status` / `code` / `error` 一起出口径。"""

    status = 400
    code = "bad_request"

    def __init__(self, message: str, *, code: str = "", status: "int | None" = None,
                 extra: "dict | None" = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        if status is not None:
            self.status = status
        self.extra = dict(extra or {})

    def payload(self) -> dict:
        body = {"error": self.message, "code": self.code}
        body.update(self.extra)
        return body


class BadRequest(MessageApiError):
    status = 400
    code = "bad_request"


class Unauthorized(MessageApiError):
    status = 401
    code = "unauthorized"


class Forbidden(MessageApiError):
    status = 403
    code = "forbidden"


class NotFound(MessageApiError):
    status = 404
    code = "not_found"


class Conflict(MessageApiError):
    status = 409
    code = "conflict"


# ══════════════════════════════════════════════════════════════════
#  建表（幂等，只做加法）
# ══════════════════════════════════════════════════════════════════

#: P1 的回执表：账号级（P2 再加设备级 `device_cursors` 的位置）。
#: `delivered_seq` = 该账号任一设备确认到的最大 seq；`read_seq` = 读到哪儿。
#: 两张口径都在同一行，`read` 隐含 `delivered`（读到必然收到）。
RECEIPTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS receipts (
    conversation_id TEXT NOT NULL,
    uid             TEXT NOT NULL,
    delivered_seq   INTEGER NOT NULL DEFAULT 0,
    read_seq        INTEGER NOT NULL DEFAULT 0,
    updated_at      TEXT NOT NULL DEFAULT (datetime('now','localtime')),
    PRIMARY KEY (conversation_id, uid),
    FOREIGN KEY (conversation_id) REFERENCES conversations(conversation_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_receipts_uid ON receipts(uid);
"""

#: `flute_messages` 的 P1 加法列（旧列一个不动）
MESSAGE_COLUMNS = {"msg_id": "TEXT", "meta": "TEXT"}
#: `credentials` 的 P1 加法列（device_key 有效期；空串 = 不过期）
CREDENTIAL_COLUMNS = {"expires_at": "TEXT DEFAULT ''"}


def ensure_api_schema(conn: sqlite3.Connection) -> dict:
    """建 P1 的表与列（幂等）。由 `db.ensure_schema()` 在启动期调用。"""
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    conn.executescript(RECEIPTS_SCHEMA)
    tables = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    added = 0
    if "flute_messages" in tables:
        cols = {r[1] for r in conn.execute(
            "PRAGMA table_info(flute_messages)").fetchall()}
        for name, decl in MESSAGE_COLUMNS.items():
            if name not in cols:
                conn.execute(f"ALTER TABLE flute_messages ADD COLUMN {name} {decl}")
                added += 1
    if "credentials" in tables:
        cols = {r[1] for r in conn.execute(
            "PRAGMA table_info(credentials)").fetchall()}
        for name, decl in CREDENTIAL_COLUMNS.items():
            if name not in cols:
                conn.execute(f"ALTER TABLE credentials ADD COLUMN {name} {decl}")
                added += 1
    # 幂等键的唯一闸：旧链路不写 msg_id ⇒ 全是 NULL，SQLite 的 UNIQUE 允许多个
    # NULL，所以这条索引只约束新接口写进来的行（旧接口行为一个字不变）。
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_flute_messages_msg_id"
        " ON flute_messages(msg_id)")
    conn.commit()
    return {"columns_added": added}


# ══════════════════════════════════════════════════════════════════
#  解析：账号（uid / handle / 别名，**不查 display_name**）
# ══════════════════════════════════════════════════════════════════

def find_account(conn: sqlite3.Connection, value: str):
    """uid → handle → 别名（历史 agent_id / 旧 handle）⇒ `accounts` 行。

    🔴 不查 display_name：它允许重名（两台机器都叫「牧羊人」是正常情况），
    按重名猜一个就是身份可伪造。别名是**精确匹配的主键**，不引入歧义。
    """
    value = (value or "").strip()
    if not value:
        return None
    if identity.is_uid(value):
        row = conn.execute(
            "SELECT * FROM accounts WHERE uid = ?",
            (identity.normalize_uid(value),)).fetchone()
        if row is not None:
            return row
    row = conn.execute(
        "SELECT * FROM accounts WHERE handle = ?", (value.lower(),)).fetchone()
    if row is not None:
        return row
    return conn.execute(
        "SELECT a.* FROM agent_aliases l JOIN accounts a ON a.uid = l.uid"
        " WHERE l.alias = ?", (value,)).fetchone()


def require_account(conn: sqlite3.Connection, value: str) -> sqlite3.Row:
    """解析不到或已停用 ⇒ 404（不泄露「存在但停用」与「不存在」的差别）。"""
    account = find_account(conn, value)
    if account is None or (account["status"] or "") != "active":
        raise NotFound(f"账号 '{value}' 不存在（按 uid / handle 寻址，不猜 display_name）")
    return account


def account_for_credential(token: str, conn: "sqlite3.Connection | None" = None,
                           cred_type: str = "device_key"):
    """`device_key` ⇒ `accounts` 行（只认未吊销、未过期、账号 active 的凭据）。

    只查 `cred_type='device_key'`：agent 凭据仍走 `accounts.account_for_key` /
    存量 token 那条老路（P1 不动鉴权层既有判据顺序）。
    """
    token = (token or "").strip()
    if not token:
        return None
    own = conn is None
    if own:
        import db
        conn = db.get_connection()
    try:
        return conn.execute(
            "SELECT a.* FROM credentials c JOIN accounts a ON a.uid = c.uid"
            " WHERE c.cred_type = ? AND c.secret_hash = ?"
            "  AND COALESCE(c.revoked_at, '') = ''"
            "  AND (COALESCE(c.expires_at, '') = ''"
            "       OR c.expires_at > datetime('now','localtime'))"
            "  AND a.status = 'active'",
            (cred_type, identity.hash_agent_key(token))).fetchone()
    finally:
        if own:
            conn.close()


def account_payload(account) -> dict:
    """/me 与消息里「这是谁」的统一形状（绝不回显凭据）。"""
    return {
        "uid": account["uid"],
        "handle": account["handle"],
        "display_name": account["display_name"],
        "kind": account["kind"],
        "status": account["status"],
        "framework": account["framework"] or "",
    }


# ══════════════════════════════════════════════════════════════════
#  解析：会话
# ══════════════════════════════════════════════════════════════════

def require_conversation(conn: sqlite3.Connection, conversation_id: str):
    row = unified_model.get_conversation(conn, conversation_id or "")
    if row is None:
        raise NotFound(f"会话 '{conversation_id}' 不存在")
    return row


def participants(row) -> tuple:
    return (row["participant_lo"], row["participant_hi"])


def require_participant(conn: sqlite3.Connection, conversation_id: str, uid: str):
    """只有会话的两个参与者能读 / 能回执 / 能往这条会话里写。非参与者一律 404。

    为什么不是 403：会话 id 本身不该成为「探针」（404 不区分「不存在」与
    「存在但你无权」）。
    """
    row = require_conversation(conn, conversation_id)
    if uid not in participants(row):
        raise NotFound(f"会话 '{conversation_id}' 不存在")
    return row


# ══════════════════════════════════════════════════════════════════
#  写：落库（新旧接口共用的一段代码）
# ══════════════════════════════════════════════════════════════════

def _now(conn: sqlite3.Connection) -> str:
    return conn.execute("SELECT datetime('now','localtime') AS t").fetchone()["t"]


def _resolve_unified(conn, *, sender_uid, target_uid, sender_label, target_label,
                     channel_id, stamp: str = ""):
    """消息归属的统一会话 + 下一个 seq + 收件方 uid。

    优先用已知的两个 uid（新接口、点对点旧接口）；解不出就走 P0 的
    参与者解析（旧频道路径支持 display_name 兜底，那是**旧链路**的兼容面）。

    返回 `(conversation_id, seq, recipient_uid)`：`recipient_uid` 为空表示
    「判定不出单一收件人」（频道广播 / 归集会话）—— 这种消息**不进**离线队列
    （队列是账号级 1:1 的），由旧链路原样处理。
    """
    pair = None
    if sender_uid and target_uid and sender_uid != target_uid:
        conversation_id = unified_model.get_or_create_conversation(
            conn, sender_uid, target_uid, created_by=sender_uid)
        pair = unified_model.sort_participants(sender_uid, target_uid)
    else:
        pair = unified_model.resolve_participants(
            conn, sender_uid=sender_uid or "", target_uid=target_uid or "",
            sender=sender_label or "", target=target_label or "",
            channel_id=channel_id or "")
        if pair:
            conversation_id = unified_model.get_or_create_conversation(
                conn, pair[0], pair[1], created_by=pair[0])
        else:
            conversation_id = unified_model.get_or_create_legacy_conversation(conn)
    recipient_uid = ""
    if pair:
        if sender_uid and sender_uid in pair:
            recipient_uid = pair[0] if pair[1] == sender_uid else pair[1]
        elif target_uid and target_uid in pair:
            recipient_uid = target_uid
    return conversation_id, unified_model.allocate_seq(
        conn, conversation_id, stamp or _now(conn)), recipient_uid


def _warn(line: str) -> None:
    """一行告警（**单次 write**）。

    为什么不用 `print(file=sys.stderr)`：`PYTHONUNBUFFERED=1`（CI 与多数进程监管器
    的默认）下 `print` 把正文与换行拆成两笔 write；stdout/stderr 共用同一 fd 时，
    并发的 stdout 行会插进这两笔中间 —— 日志被拼断（test_log_convention 守着它）。
    """
    try:
        os.write(2, (line.rstrip("\n") + "\n").encode("utf-8", "replace"))
    except OSError:                                # pragma: no cover - fd 已关
        pass


def _in_savepoint(conn, name, fn):
    """SAVEPOINT 隔离（与 P0 镜像写同一纪律）：失败只告警，不毒化主事务。

    例外：**写锁冲突**（`sqlite3.OperationalError`）必须原样上抛 —— 那不是
    「镜像面写坏了」，而是本次事务没拿到写锁。调用方的有界重试（rollback + 重试）
    才是它的处理方式；在这里吞掉等于把一次可重试的冲突变成一条静默缺列的消息。
    """
    conn.execute(f"SAVEPOINT {name}")
    try:
        result = fn()
    except sqlite3.OperationalError:
        conn.execute(f"ROLLBACK TO {name}")
        conn.execute(f"RELEASE {name}")
        raise
    except Exception as exc:                       # noqa: BLE001 - 见下方 docstring
        conn.execute(f"ROLLBACK TO {name}")
        conn.execute(f"RELEASE {name}")
        _warn(f"[flute][WARN] 统一模型写入失败（主链路不受影响）：{exc}")
        return None
    conn.execute(f"RELEASE {name}")
    return result


def find_by_client_msg_id(conn, msg_id: str):
    if not msg_id:
        return None
    return conn.execute(
        "SELECT * FROM flute_messages WHERE msg_id = ?", (msg_id,)).fetchone()


def insert_message(conn: sqlite3.Connection, *,
                   channel_id: str, sender_label: str, content: str, msg_type: str,
                   sender_uid: str = "", target_uid: str = "", target_label: str = "",
                   to_name: str = "", story_id: str = "", origin: str = "",
                   delivery_status: str = "pending",
                   legacy_conversation_id: str = "", meta: "dict | None" = None,
                   client_msg_id: "str | None" = None,
                   strict: bool = False) -> dict:
    """**唯一写口**：插一行 `flute_messages` + 分配会话内 seq。

    新旧接口的分工就这一句：

      · 新接口（`POST /api/v1/messages`）：`client_msg_id` 有值、`strict=True`
        （统一模型写不出来必须响亮失败，因为 seq 是对发送方的承诺）。
      · 旧接口（`/messages/to`、`/channels/*`）：`client_msg_id=None`、
        `strict=False`（统一模型面失败**不得**影响旧链路 —— P0 纪律）。

    幂等：`client_msg_id` 命中既有行 ⇒ `duplicate=True`，**不插第二行**。
    调用方必须处在写事务里（`BEGIN IMMEDIATE`）：seq 分配是「读 last_seq +
    写 last_seq」，分开就重号。
    """
    client_msg_id = (client_msg_id or "").strip() or None
    if client_msg_id:
        prev = find_by_client_msg_id(conn, client_msg_id)
        if prev is not None:
            return _stored_payload(prev, duplicate=True)

    stamp = _now(conn)

    # 🔴 先拿写锁，再做「读 last_seq + 写 last_seq」。
    # 为什么不能靠第一条 DML 隐式开事务：WAL 里「先读后写」的 DEFERRED 事务，
    # 一旦在 snapshot 之后有别的连接提交过，写升级会**立刻** `database is locked`
    # （busy_timeout 对「快照过期」不生效，不排队也不重试）。实测：对端没有 WS
    # 连接时告警线程随手一写，旧链路的统一写入就被判成 locked（20 线程风暴必现）。
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")

    def _unified_part():
        return _resolve_unified(conn, sender_uid=sender_uid, target_uid=target_uid,
                                sender_label=sender_label, target_label=target_label,
                                channel_id=channel_id, stamp=stamp)

    if strict:
        conversation_id, seq, recipient_uid = _unified_part()
    else:
        # 旧链路：统一模型面失败**不得**影响主链路（P0 纪律）。整段包在同一个
        # SAVEPOINT 里 —— seq 分配与 last_seq 推进必须一起成功或一起回滚。
        resolved = _in_savepoint(conn, "unified_conv", _unified_part)
        if resolved is None:
            conversation_id, seq, recipient_uid = "", None, ""
        else:
            conversation_id, seq, recipient_uid = resolved

    meta_json = ""
    if meta:
        try:
            meta_json = json.dumps(meta, ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError):
            if strict:
                raise BadRequest("meta 必须是可序列化为 JSON 的对象")
            meta_json = ""

    cursor = conn.execute(
        "INSERT INTO flute_messages (channel_id, sender, content, msg_type, story_id,"
        " delivery_status, to_name, conversation_id, origin, sender_uid, target_uid,"
        " msg_id, meta, unified_conv_id, seq, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        " ON CONFLICT(msg_id) DO NOTHING",
        (channel_id, sender_label, content, msg_type, story_id or "",
         delivery_status, to_name or "", legacy_conversation_id or "", origin or "",
         sender_uid or "", target_uid or "", client_msg_id, meta_json,
         conversation_id, seq, stamp),
    )
    if cursor.rowcount == 0 and client_msg_id:
        # 并发下 ON CONFLICT 命中（本进程内不该发生：写事务是串行的；这条分支是
        # 「世界不按假设运转」时的正确退路 —— 返回既有那条，而不是造第二行）。
        prev = find_by_client_msg_id(conn, client_msg_id)
        if prev is not None:
            return _stored_payload(prev, duplicate=True)

    # 多设备投递（P2）：**落库即入队**（同一事务）。队列行是「还没被任何设备确认
    # 收到」的账；任一设备 ack ⇒ 出队（`note_device_delivery`）。
    # 失败不伤主链路（SAVEPOINT 隔离）：消息已在库里，最坏也只是少一行队列账，
    # 客户端按会话 seq 同步仍能补齐 —— 与「落库成功才回 201」的承诺不冲突。
    if recipient_uid and conversation_id:
        row = conn.execute("SELECT * FROM flute_messages WHERE id = ?",
                           (int(cursor.lastrowid or 0),)).fetchone()
        _in_savepoint(conn, "pending_queue",
                      lambda: unified_delivery.enqueue_message(conn, row, recipient_uid))

    # 表情回执的撤回（设计 §七）：对端智能体说话了 ⇒ 撤掉它之前那些消息上的
    # `system 👀`。判据在 `reactions.clear_receipts`（发送方必须是 agent），
    # 失败只降级 —— 记过程面失败不得影响「消息已落库」这个内容面结果。
    cleared = _in_savepoint(
        conn, "receipt_reactions",
        lambda: reactions.clear_receipts(conn, conversation_id=conversation_id,
                                         sender_uid=sender_uid, seq=seq)) or []
    return {
        "id": int(cursor.lastrowid or 0),
        "msg_id": client_msg_id or "",
        "conversation_id": conversation_id,
        "seq": seq,
        "created_at": stamp,
        "duplicate": False,
        "receipts_cleared": cleared,
    }


def _stored_payload(row, *, duplicate: bool) -> dict:
    return {
        "id": int(row["id"]),
        "msg_id": row["msg_id"] or "",
        "conversation_id": row["unified_conv_id"] or "",
        "seq": int(row["seq"]) if row["seq"] is not None else None,
        "created_at": row["created_at"] or "",
        "duplicate": duplicate,
        "receipts_cleared": [],
    }


# ══════════════════════════════════════════════════════════════════
#  新接口：发送
# ══════════════════════════════════════════════════════════════════

def normalize_msg_id(value) -> str:
    msg_id = str(value or "").strip()
    if not msg_id:
        raise BadRequest("msg_id 必填（客户端生成的 ULID；它是幂等键）",
                         code="msg_id_required")
    if not MSG_ID_PATTERN.match(msg_id):
        raise BadRequest(
            "msg_id 形状不合法（8-128 位字母/数字/下划线/连字符；ULID 26 位）",
            code="invalid_msg_id")
    return msg_id


def normalize_meta(value) -> dict:
    if value in (None, "", b""):
        return {}
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return {}
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            raise BadRequest("meta 必须是 JSON 对象（收到非法 JSON 字符串）",
                             code="invalid_meta")
    if not isinstance(value, dict):
        raise BadRequest("meta 必须是 JSON 对象", code="invalid_meta")
    return dict(value)


def require_reply_to(msg_type: str, meta: dict) -> None:
    """`reply/feedback/deliver` 必须带 `meta.reply_to`（设计 §12 的硬约束）。

    不加这条，agent 的回包在多轮会话里会张冠李戴 —— 收到方无法判断这是回的
    哪一条，于是把另一条请求当成前提继续干。
    """
    canonical = _spec().canonical_type(msg_type or "")
    if canonical not in REPLY_REQUIRED_TYPES:
        return
    reply_to = str(meta.get("reply_to") or "").strip()
    if not reply_to:
        raise BadRequest(
            f"msg_type={msg_type} 必须带 meta.reply_to（被回复消息的 msg_id）",
            code="reply_to_required",
            extra={"msg_type": msg_type, "required": "meta.reply_to"})


def send_message(conn: sqlite3.Connection, *, sender_uid: str, to: str,
                 msg_id, msg_type: str = "", content: str = "",
                 meta: "dict | None" = None,
                 conversation_id: str = "") -> dict:
    """统一发送（人 / agent 同一套）。调用方负责：凭据鉴权 + `BEGIN IMMEDIATE`。

    返回 `{status, duplicate, msg_id, conversation_id, seq, created_at, message_id,
    target}` —— `status` 201 首投 / 200 重复提交。
    """
    sender = require_account(conn, sender_uid)
    sender_uid = sender["uid"]

    msg_id = normalize_msg_id(msg_id)
    # 幂等键归发送方：同一个 msg_id 被**别人**用过 ⇒ 409（否则等于可以用别人的
    # 幂等键把消息顶掉，或者反过来读到别人的那条）。
    prev = find_by_client_msg_id(conn, msg_id)
    if prev is not None and (prev["sender_uid"] or "") != sender_uid:
        raise Conflict(f"msg_id '{msg_id}' 已被其他发送方使用",
                       code="msg_id_conflict")
    msg_type = (msg_type or _spec().default_message_type()).strip()
    if not msg_type:
        raise BadRequest("msg_type 不能为空（缺省应为 chat）")
    content = content if isinstance(content, str) else ""
    if not content.strip():
        raise BadRequest("content 必填且不能为空白", code="content_required")
    meta = normalize_meta(meta)
    require_reply_to(msg_type, meta)

    to = str(to or "").strip()
    if not to:
        raise BadRequest("to 必填（uid 或 handle）", code="to_required")
    target = require_account(conn, to)
    if target["uid"] == sender_uid:
        raise BadRequest("不能给自己发消息 · Cannot send to self",
                         code="send_to_self")

    if conversation_id:
        conv = require_participant(conn, conversation_id, sender_uid)
        if target["uid"] not in participants(conv):
            raise BadRequest(
                "conversation_id 与 to 不一致：收件方不是这条会话的参与者",
                code="conversation_mismatch",
                extra={"conversation_id": conversation_id,
                       "participants": list(participants(conv))})
    else:
        conv = None

    lo, hi = unified_model.sort_participants(sender_uid, target["uid"])
    stored = insert_message(
        conn,
        channel_id=f"dm:{lo}:{hi}",
        sender_label=sender_uid,
        target_label=target["handle"],
        sender_uid=sender_uid,
        target_uid=target["uid"],
        to_name=target["handle"],
        content=content,
        msg_type=msg_type,
        meta=meta,
        client_msg_id=msg_id,
        strict=True,
    )
    if not stored["duplicate"]:
        # 发送方自己当然读过自己发的这条 ⇒ 回执面立刻对齐，未读数不为负数。
        upsert_receipt(conn, conversation_id=stored["conversation_id"],
                       uid=sender_uid, seq=stored["seq"], state="read")
    return {
        "status": 200 if stored["duplicate"] else 201,
        "duplicate": stored["duplicate"],
        "msg_id": stored["msg_id"] or msg_id,
        "conversation_id": stored["conversation_id"] or (conversation_id or ""),
        "seq": stored["seq"],
        "created_at": stored["created_at"],
        "message_id": stored["id"],
        "msg_type": msg_type,
        "sender_uid": sender_uid,
        "to": target["handle"],
        "resolved_target": target["uid"],
        "resolved_target_kind": target["kind"],
        # 表情回执撤回（设计 §七）：对端智能体的新消息会让它之前那些 👀 消失。
        # 事件由调用方在 commit 之后追加（事件面晚于内容面，不能反序）。
        "receipts_cleared": stored.get("receipts_cleared") or [],
    }


# ══════════════════════════════════════════════════════════════════
#  读：会话 / 消息
# ══════════════════════════════════════════════════════════════════

def parse_meta(raw) -> dict:
    try:
        value = json.loads(raw or "{}")
    except (json.JSONDecodeError, TypeError):
        return {}
    return value if isinstance(value, dict) else {}


def message_payload(conn, row, *, sender_account=None, uid: str = "",
                    reactions_map=None) -> dict:
    """一条消息的对外形状。

    `reactions` 是设计 §七 的加法：`[{emoji, count, mine}]`，`mine` 由**当前
    读者**的 uid 判定。整页读过时调用方应传 `reactions_map`（一次查询覆盖整页），
    单条读过（WS 帧 / 会话尾条）不传就按单条回表。
    """
    account = sender_account
    if account is None and (row["sender_uid"] or ""):
        account = conn.execute(
            "SELECT * FROM accounts WHERE uid = ?", (row["sender_uid"],)).fetchone()
    meta = parse_meta(row["meta"])
    row_id = int(row["id"])
    if reactions_map is not None:
        reaction_items = reactions_map.get(row_id) or []
    else:
        reaction_items = reactions.for_messages(conn, [row_id], uid).get(row_id) or []
    return {
        "id": row_id,
        "msg_id": row["msg_id"] or "",
        "conversation_id": row["unified_conv_id"] or "",
        "seq": int(row["seq"]) if row["seq"] is not None else None,
        "sender_uid": row["sender_uid"] or "",
        "sender_handle": account["handle"] if account else "",
        "sender_kind": account["kind"] if account else "",
        "msg_type": row["msg_type"] or "",
        "content": row["content"] or "",
        "meta": meta,
        "reply_to": str(meta.get("reply_to") or ""),
        "delivery_status": row["delivery_status"] or "",
        "reactions": reaction_items,
        "created_at": row["created_at"] or "",
    }


# ── WS 帧：唯一形状来源 ────────────────────────────────────────────
#
# WS 面（实时帧 / 补发帧）**不**把裸 DB 行发上线：形状唯一来源是
# `message_payload()`（与 HTTP 面同一份）。帧上只允许多两类键：
#
#   * `WS_FRAME_EXTRA_KEYS`      —— 文档化的帧级加法（目前只有 `replayed`）
#   * `WS_FRAME_DEPRECATED_ALIASES` / `WS_FRAME_DEPRECATED_EXTRAS`
#                                —— 给 v0.x 旧适配器留的**读法**（值从 DB 行
#                                   原样带出，语义不新增）：
#
# 身份**只看 `sender_uid`**（`sender` 是旧名字，不可用于鉴权/过滤）；
# `conversation_id` 在 WS 与 HTTP 两个面都是统一会话号 `cv_…`，
# legacy `conv-…` 只在 `legacy_conversation_id` 里出现。
# 契约与对照表：docs/ws-message-frames.md。
WS_FRAME_EXTRA_KEYS = ("replayed",)

#: 形状层面的旧名字（每帧都带，值取自 DB 行）
WS_FRAME_DEPRECATED_ALIASES = (
    "sender",               # 旧：发送方 agent_id 文本（权威字段是 sender_uid）
    "type",                 # 旧：= msg_type
    "channel_id",           # 旧：频道键（DM 也有）
    "story_id",             # 旧：Story 归属
    "origin",               # 旧：来源标记
    "to_name",              # 旧：收件方显示名
    "target_uid",           # 旧：收件方 uid（与 sender_uid 成对）
    "unified_conv_id",      # 旧：= conversation_id（同值，兼容旧读法）
    "legacy_conversation_id",   # legacy `conv-…`：**明确命名**，不占 conversation_id
)

#: 只在**实时帧**的旧调用点出现的键（补发帧不带）
WS_FRAME_DEPRECATED_EXTRAS = (
    "dm",                   # 旧：这是一条 DM
    "to",                   # 旧：收件方标签
    "conversation",         # 旧：v4.5 会话回执（终态提示）
)


def _row_value(row, key: str, default=""):
    """从 DB 行（`sqlite3.Row` 或 dict）取一个键；缺列/空值都退回 `default`。"""
    try:
        value = row[key]
    except (KeyError, IndexError, TypeError):
        return default
    return default if value is None else value


def ws_message_frame(conn, row, *, uid: str = "", replayed: bool = False,
                     extra: "dict | None" = None) -> dict:
    """一条消息 → WS 帧（实时帧与补发帧同一形状）。

    `message_payload()` 是唯一形状来源；这里只补**显式废弃别名**（见
    `WS_FRAME_DEPRECATED_ALIASES`）与帧级加法 `replayed`（仅补发）。

    `uid` 是**收件方/读者**的 uid：`reactions[].mine` 与 `sender_kind` 的判定
    都按它算（与 HTTP 面同口径）。频道广播一次编码投多方时传 `""`。
    """
    frame = message_payload(conn, row, uid=uid)
    frame["sender"] = _row_value(row, "sender")
    frame["type"] = frame["msg_type"]
    frame["channel_id"] = _row_value(row, "channel_id")
    frame["story_id"] = _row_value(row, "story_id")
    frame["origin"] = _row_value(row, "origin")
    frame["to_name"] = _row_value(row, "to_name")
    frame["target_uid"] = _row_value(row, "target_uid")
    # 旧名字：统一会话号（与 conversation_id 同值，不再承载 legacy conv-…）
    frame["unified_conv_id"] = frame["conversation_id"]
    # legacy 会话号只在明确命名的字段里出现
    frame["legacy_conversation_id"] = _row_value(row, "conversation_id")
    if replayed:
        frame["replayed"] = True
    if extra:
        frame.update(extra)
    return frame


def conversation_payload(conn, row, uid: str) -> dict:
    """一条会话的对外形状（会话列表 / 单条会话共用）。"""
    peer_uid = row["participant_hi"] if row["participant_lo"] == uid else row["participant_lo"]
    peer = conn.execute("SELECT * FROM accounts WHERE uid = ?", (peer_uid,)).fetchone()
    receipt = conn.execute(
        "SELECT delivered_seq, read_seq FROM receipts"
        " WHERE conversation_id = ? AND uid = ?",
        (row["conversation_id"], uid)).fetchone()
    last_seq = int(row["last_seq"] or 0)
    read_seq = int(receipt["read_seq"] or 0) if receipt else 0
    tail = conn.execute(
        "SELECT * FROM flute_messages WHERE unified_conv_id = ? AND seq IS NOT NULL"
        " ORDER BY seq DESC LIMIT 1", (row["conversation_id"],)).fetchone()
    payload = {
        "conversation_id": row["conversation_id"],
        "peer": account_payload(peer) if peer else {"uid": peer_uid, "handle": "",
                                                   "display_name": "",
                                                   "kind": "", "status": "",
                                                   "framework": ""},
        "participants": [row["participant_lo"], row["participant_hi"]],
        "last_seq": last_seq,
        "last_message_at": row["last_message_at"] or "",
        "read_seq": read_seq,
        "delivered_seq": int(receipt["delivered_seq"] or 0) if receipt else 0,
        "unread_count": max(0, last_seq - read_seq),
        "created_at": row["created_at"] or "",
    }
    if tail is not None:
        payload["last_message"] = message_payload(conn, tail, uid=uid)
    return payload


def list_conversations(conn: sqlite3.Connection, uid: str) -> list:
    """我的会话（按 last_message_at 倒序）。

    同一秒内发出的多条消息 `last_message_at` 相同（列是秒级时间戳），所以要再按
    「会话里最后一条消息的 id」倒序 —— 否则同一秒里的两条会话顺序取决于 ULID 的
    随机位，等于随机排序。
    """
    rows = conn.execute(
        "SELECT c.*,"
        " (SELECT MAX(m.id) FROM flute_messages m"
        "   WHERE m.unified_conv_id = c.conversation_id) AS tail_id"
        " FROM conversations c"
        " WHERE c.participant_lo = ? OR c.participant_hi = ?"
        " ORDER BY COALESCE(NULLIF(c.last_message_at, ''), c.created_at) DESC,"
        "          COALESCE(tail_id, 0) DESC, c.conversation_id DESC",
        (uid, uid)).fetchall()
    return [conversation_payload(conn, row, uid) for row in rows]


def get_conversation(conn: sqlite3.Connection, uid: str, conversation_id: str) -> dict:
    row = require_participant(conn, conversation_id, uid)
    return conversation_payload(conn, row, uid)


def list_messages(conn: sqlite3.Connection, uid: str, conversation_id: str, *,
                  after_seq: "int | str | None" = None,
                  before_seq: "int | str | None" = None,
                  limit: "int | str" = DEFAULT_PAGE_LIMIT) -> dict:
    """增量 / 分页读，两个方向各一个游标（**互斥**，同时给就 400）。

      * ``after_seq=N``  ⇒ 只给 ``seq > N`` 的、升序 —— 断线重连「补齐新的」
        （老调用方把它当默认 0，语义不变）
      * ``before_seq=N`` ⇒ 只给 ``seq < N`` 的 —— 上滑翻旧。SQL 取 ``DESC LIMIT``
        拿**最近**的一页，再翻转回升序返回：页内顺序永远是从旧到新，客户端只管
        往顶上贴。``has_more`` 在这条路径上表示「还有更旧的」。

    两个游标不同时给：``after_seq`` 的 ``has_more`` 是「还有更新的」，
    ``before_seq`` 的是「还有更旧的」—— 混在一起调用方没法判读翻页方向。
    """
    conv = require_participant(conn, conversation_id, uid)
    if after_seq is not None and before_seq is not None:
        raise BadRequest("after_seq 与 before_seq 互斥，只能给一个",
                         code="conflicting_cursors")
    try:
        limit = int(limit)
    except (TypeError, ValueError):
        raise BadRequest("limit 必须是正整数", code="invalid_limit")
    limit = min(MAX_PAGE_LIMIT, max(1, limit))

    if before_seq is not None:
        try:
            before_seq = max(0, int(before_seq))
        except (TypeError, ValueError):
            raise BadRequest("before_seq 必须是非负整数", code="invalid_before_seq")
        rows = conn.execute(
            "SELECT * FROM flute_messages WHERE unified_conv_id = ? AND seq IS NOT NULL"
            " AND seq < ? ORDER BY seq DESC LIMIT ?",
            (conversation_id, before_seq, limit + 1)).fetchall()
        has_more = len(rows) > limit
        rows = list(reversed(rows[:limit]))
        after_seq = 0
    else:
        try:
            after_seq = max(0, int(after_seq or 0))
        except (TypeError, ValueError):
            raise BadRequest("after_seq 必须是非负整数", code="invalid_after_seq")
        rows = conn.execute(
            "SELECT * FROM flute_messages WHERE unified_conv_id = ? AND seq IS NOT NULL"
            " AND seq > ? ORDER BY seq ASC LIMIT ?",
            (conversation_id, after_seq, limit + 1)).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
    reaction_map = reactions.for_messages(conn, [r["id"] for r in rows], uid)
    return {
        "conversation_id": conversation_id,
        "messages": [message_payload(conn, row, uid=uid, reactions_map=reaction_map)
                     for row in rows],
        "last_seq": int(conv["last_seq"] or 0),
        "after_seq": after_seq,
        "before_seq": before_seq or 0,
        "has_more": has_more,
    }


# ══════════════════════════════════════════════════════════════════
#  回执（P1：账号级；P2 再加设备级游标）
# ══════════════════════════════════════════════════════════════════

def upsert_receipt(conn: sqlite3.Connection, *, conversation_id: str, uid: str,
                   seq: int, state: str) -> dict:
    """回执只升不降（`max()`）：游标回退 = 重复投递，客户端没有这个诉求。"""
    seq = int(seq or 0)
    if not conversation_id or not uid:
        raise ValueError("conversation_id 与 uid 都不能为空")
    row = conn.execute(
        "SELECT delivered_seq, read_seq FROM receipts"
        " WHERE conversation_id = ? AND uid = ?", (conversation_id, uid)).fetchone()
    delivered = int(row["delivered_seq"] or 0) if row else 0
    read = int(row["read_seq"] or 0) if row else 0
    if state == "read":
        # 读到必然收到：read 同时把 delivered 拉齐
        delivered, read = max(delivered, seq), max(read, seq)
    else:
        delivered = max(delivered, seq)
    conn.execute(
        "INSERT INTO receipts (conversation_id, uid, delivered_seq, read_seq, updated_at)"
        " VALUES (?, ?, ?, ?, datetime('now','localtime'))"
        " ON CONFLICT(conversation_id, uid) DO UPDATE SET"
        "  delivered_seq = excluded.delivered_seq,"
        "  read_seq = excluded.read_seq,"
        "  updated_at = excluded.updated_at",
        (conversation_id, uid, delivered, read))
    return {"conversation_id": conversation_id, "uid": uid,
            "delivered_seq": delivered, "read_seq": read}


def record_receipt(conn: sqlite3.Connection, *, uid: str, conversation_id: str,
                   seq, state: str, device_id: str = "") -> dict:
    """回执的语义面（鉴权在 server 侧先做）。

    delivered 是**设备级**事实、read 是**账号级**事实（设计 §4）—— 两者的落点：

      * `receipts`（账号级）        任一设备 ack ⇒ 账号级 delivered / read（只升不降）
      * `device_cursors`（设备级）  给了 `device_id` 才写：`last_seq` / `last_read_seq`
      * `pending_deliveries`        账号级 delivered ⇒ 该会话 seq 之前的队列行出队

    只报 `delivered` 不报 `read` 的客户端（agent 常见）行为与 P1 完全一致；
    多带一个 `device_id` 只是多了设备游标与出队两笔账。
    """
    conv = require_participant(conn, conversation_id, uid)
    state = str(state or "").strip()
    if state not in RECEIPT_STATES:
        raise BadRequest(
            f"state 取值非法（合法：{' / '.join(RECEIPT_STATES)}）",
            code="invalid_receipt_state", extra={"allowed": list(RECEIPT_STATES)})
    try:
        seq = int(seq)
    except (TypeError, ValueError):
        raise BadRequest("seq 必须是正整数", code="invalid_seq")
    if seq <= 0:
        raise BadRequest("seq 必须是正整数", code="invalid_seq")
    last_seq = int(conv["last_seq"] or 0)
    if seq > last_seq:
        raise BadRequest(
            f"seq 超出会话进度（last_seq={last_seq}）", code="seq_ahead_of_conversation",
            extra={"last_seq": last_seq})

    device_id = str(device_id or "").strip()
    if device_id:
        # 设备级 + 账号级 + 出队：一次写全（`note_device_delivery` 是唯一写口）
        result = unified_delivery.note_device_delivery(
            conn, uid=uid, device_id=device_id, conversation_id=conversation_id,
            seq=seq, state=state)
    else:
        result = upsert_receipt(conn, conversation_id=conversation_id, uid=uid,
                                seq=seq, state=state)
        if state in RECEIPT_STATES:
            # 账号级 delivered ⇒ 队列出队（没有设备 ≠ 不算收到：HTTP 回执就是 ack）
            unified_delivery.drop_through(conn, uid, conversation_id, seq)
    result["seq"] = seq
    result["state"] = state
    result["device_id"] = device_id
    return result


__all__ = [
    "MessageApiError", "BadRequest", "Unauthorized", "Forbidden", "NotFound",
    "Conflict",
    "MSG_ID_PATTERN", "RECEIPT_STATES", "REPLY_REQUIRED_TYPES", "DEVICE_KEY_TTL_DAYS",
    "ensure_api_schema", "find_account", "require_account", "account_for_credential",
    "account_payload", "require_conversation", "require_participant",
    "normalize_msg_id", "normalize_meta", "require_reply_to",
    "insert_message", "find_by_client_msg_id",
    "send_message", "list_conversations", "get_conversation", "list_messages",
    "parse_meta", "message_payload", "conversation_payload",
    "WS_FRAME_EXTRA_KEYS", "WS_FRAME_DEPRECATED_ALIASES",
    "WS_FRAME_DEPRECATED_EXTRAS", "ws_message_frame",
    "upsert_receipt", "record_receipt",
]
