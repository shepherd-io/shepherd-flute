#!/usr/bin/env python3
"""附件（files）—— 上传 / 鉴权下载 / 发送时的归属校验

设计真源：`Obsidian/🎨 设计部/牧笛网页端-附件能力设计方案.md` §四（服务端）。

三条铁律（写进代码，而不是只写进文档）：

1. **磁盘名一律 `file_id`**：上传体里的文件名可以带 `../`，但它**永远不进路径** ——
   路径穿越在这一层就不可能发生。原名只用于展示（`Content-Disposition`）。
2. **不污染消息语义**：附件是 `meta.attachments` 载荷。一条消息带 5 个附件，仍然只
   落 `flute_messages` **一行**、`seq` 只推一格（消息形状零改动）。
3. **失败不留半条记录**：临时文件 → sha256 → 落库（事务内）→ `os.replace`。
   任一步失败 ⇒ 回滚 + 删临时文件。**库里有行 ⇒ 磁盘上一定有字节**。

⚠️ 为什么下载 403 而不是 404：`file_id` 是不可猜的 ULID，泄漏渠道是「同会话转发」
而不是枚举 —— 语义要能排障（「你没权」和「它不存在」是两件事），所以按实话回。
⚠️ 为什么 messages 的 404 用 `require_participant` 的旧口径、而这里用 403：会话 id
是**可枚举的**引用，附件 id 不是；两者的遮挡动机不同，不强行统一。
"""

from __future__ import annotations

import hashlib
import mimetypes
import os
import re
import sqlite3
import time
from urllib.parse import quote, unquote

import unified_messages
from unified_messages import BadRequest

#: 单个文件上限（设计 §4.2：25MB；`FLUTE_MAX_FILE_BYTES` 可覆盖）
DEFAULT_MAX_FILE_BYTES = 25 * 1024 * 1024
#: 一条消息最多几个附件（设计 §4.2）
DEFAULT_MAX_ATTACHMENTS = 5
#: 一条消息的附件合计上限（设计 §4.2：50MB；`FLUTE_MAX_MESSAGE_ATTACH_BYTES` 可覆盖）
DEFAULT_MAX_MESSAGE_ATTACH_BYTES = 50 * 1024 * 1024

#: 落盘目录名（`{DB_DIR}/files/YYYYMM/{file_id}`）
STORE_DIR = "files"

#: multipart 边界与头部占的字节：判定「超限」时给的有界余量。给这个余量是为了让
#: 「只是刚过线」的请求仍能**读完**再回 413 —— 边读边回 413 会让客户端在 write 侧
#: 看到 `BrokenPipe`，那个 413 就丢了。
UPLOAD_SLACK_BYTES = 256 * 1024

#: 声明长度超过这个数就**不再读**（回 413 关连接）。上限是 25MB，64MB 的读上限
#: 足以完整排空「26MB 这类刚超限」的请求，又不至于被一个声称 10GB 的请求读爆内存。
UPLOAD_READ_CEILING = 64 * 1024 * 1024

#: 流式拷贝的块大小（下载不整读进内存）
CHUNK = 64 * 1024

#: 允许 `inline` 的图片类型（白名单，不含 svg：`image/svg+xml` 是可执行脚本的
#: XML，在浏览器里 inline 打开等于给上传者一个同源执行口）
INLINE_MIME = frozenset({
    "image/png", "image/jpeg", "image/gif", "image/webp", "image/bmp",
    "image/avif", "image/heic", "image/heif",
})

_MIME_RE = re.compile(r"^[a-z0-9][a-z0-9.+-]*/[a-z0-9][a-z0-9.+-]*$")


class PayloadTooLarge(unified_messages.MessageApiError):
    """413：上传体超上限。走 `MessageApiError` ⇒ server 侧一个出口翻译，不另起判据。"""

    status = 413
    code = "file_too_large"


def _env_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def max_file_bytes() -> int:
    """单个文件上限（**调用时读**环境变量：同一进程里可被运维临时调整）。"""
    return _env_int("FLUTE_MAX_FILE_BYTES", DEFAULT_MAX_FILE_BYTES)


def max_attachments() -> int:
    return _env_int("FLUTE_MAX_ATTACHMENTS", DEFAULT_MAX_ATTACHMENTS)


def max_message_attach_bytes() -> int:
    return _env_int("FLUTE_MAX_MESSAGE_ATTACH_BYTES", DEFAULT_MAX_MESSAGE_ATTACH_BYTES)


def human_mb(value: int) -> str:
    """`26214400` ⇒ `25MB`（只用于错误文案，四舍五入到整数）。"""
    return f"{max(1, round(value / (1024 * 1024)))}MB"


# ══════════════════════════════════════════════════════════════════
#  multipart 解析（stdlib，无第三方依赖；`cgi` 在 3.13 已移除）
# ══════════════════════════════════════════════════════════════════

def _boundary(content_type: str) -> str:
    """`multipart/form-data; boundary=xxx` ⇒ `xxx`（支持带引号）。"""
    for piece in (content_type or "").split(";"):
        key, sep, value = piece.partition("=")
        if sep and key.strip().lower() == "boundary":
            value = value.strip()
            if value.startswith('"') and value.endswith('"') and len(value) >= 2:
                value = value[1:-1]
            return value
    return ""


def _disposition_params(value: str) -> dict:
    """`form-data; name="file"; filename="a.png"` ⇒ `{name, filename}`。

    只处理本接口会用到的三种形态：`k=v` / `k="v"` / `k*=UTF-8''v`（RFC 5987）。
    `filename*` 优先于 `filename`（同一份表单里两者都给时，前者是解码后的真名）。
    """
    params: dict = {}
    for piece in (value or "").split(";"):
        key, sep, raw = piece.partition("=")
        key = key.strip().lower()
        if not sep or not key:
            continue
        raw = raw.strip()
        if raw.startswith('"') and raw.endswith('"') and len(raw) >= 2:
            raw = raw[1:-1].replace('\\"', '"')
        if key.endswith("*"):
            _, _, encoded = raw.partition("''")
            if not encoded:
                _, _, encoded = raw.partition("'")
            params[key[:-1]] = unquote(encoded or raw, encoding="utf-8", errors="replace")
        else:
            params.setdefault(key, raw)
    return params


def parse_multipart(content_type: str, body: bytes) -> list:
    """`multipart/form-data` ⇒ `[{name, filename, content_type, data}]`。

    整读进内存而不是流式状态机：上限 25MB，代价可控，换来的是这段代码能被一眼看完。
    真要分片上传是另一套设计（设计 §九 已排除 v1）。

    🔴 只剥「传输用」的 CRLF：部件正文一律原样保留 —— 文件名可以是 `-`，内容也可以
    只有 `\\r\\n`，按内容做 strip 会把它们吃掉（sha256 就对不上了）。
    """
    boundary = _boundary(content_type)
    if not boundary:
        return []
    delimiter = b"--" + boundary.encode("utf-8", "replace")
    parts = []
    for raw in body.split(delimiter):
        if not raw or raw.startswith(b"--"):
            # 前导 preamble（可能为空）/ 收尾 `--\r\n`（CLOSE delimiter）
            continue
        if raw.startswith(b"\r\n"):
            raw = raw[2:]
        if raw.endswith(b"\r\n"):
            raw = raw[:-2]
        head, sep, data = raw.partition(b"\r\n\r\n")
        if not sep:
            continue                       # 没有空行 ⇒ 不是部件（多半是收尾残留）
        headers = {}
        for line in head.split(b"\r\n"):
            name, sep2, value = line.partition(b":")
            if not sep2:
                continue
            headers[name.strip().lower().decode("ascii", "replace")] = \
                value.strip().decode("utf-8", "replace")
        params = _disposition_params(headers.get("content-disposition", ""))
        parts.append({
            "name": params.get("name", ""),
            "filename": params.get("filename", ""),
            "content_type": headers.get("content-type", ""),
            "data": data,
        })
    return parts


def pick_file_part(parts: list) -> dict:
    """取上传部件：优先字段名 `file`，否则第一个**带文件名**的部件。

    没有文件名的部件是普通表单字段（如备注），不是文件 —— 缺文件就该 400，不能
    拿一个空部件当「文件」存下来。
    """
    for part in parts:
        if part["name"] == "file" and part["filename"]:
            return part
    for part in parts:
        if part["filename"]:
            return part
    raise BadRequest("缺少文件字段（multipart/form-data，字段名 file）",
                     code="file_required")


# ══════════════════════════════════════════════════════════════════
#  元信息规范化：名字只用于展示，mime 会进响应头
# ══════════════════════════════════════════════════════════════════

def normalize_name(raw: str, fallback: str) -> str:
    """上传声明的文件名 ⇒ 展示名。

    只留**叶子**（`os.path.basename`）：`../../etc/passwd` ⇒ `passwd`。名字在库里
    只是展示值、磁盘名是 `file_id`，所以这里不是在「防注入」，而是不让库里出现
    一串看着像路径的东西（排障时误导人）。
    """
    name = os.path.basename((raw or "").replace("\\", "/")).strip()
    name = "".join(ch for ch in name if ch.isprintable() and ch not in '"\r\n')
    return name[:200] or fallback


def normalize_mime(raw: str, name: str) -> str:
    """上传声明的 mime ⇒ 落库值。

    只留 media type 本体（去掉 `; charset=…`）并拒收形状不合法的值：这个值会被
    原样写进下载响应的 `Content-Type`，任何控制字符都是响应头注入面。
    声明的缺省 / 非法时按扩展名猜，仍猜不出就是 `application/octet-stream`。
    """
    value = (raw or "").split(";")[0].strip().lower()
    if not _MIME_RE.match(value):
        value = mimetypes.guess_type(name or "")[0] or ""
    return value if _MIME_RE.match(value) else "application/octet-stream"


def content_disposition(mime: str, name: str) -> str:
    """`inline; filename="a.png"` / `attachment; filename*=UTF-8''%E4%B8%AD.png`。

    图片 inline（对话里直接看），其它 attachment（点了才下）。文件名走
    `filename*=UTF-8''…` —— 中文名不经 percent-encoding 会被多数客户端截断或乱码；
    再给一个纯 ASCII 的 `filename=` 兜底（老客户端只认这一种）。
    """
    disposition = "inline" if (mime or "") in INLINE_MIME else "attachment"
    stem = (name or "").strip() or "file"
    base, suffix = os.path.splitext(stem)
    raw_ascii = base.encode("ascii", "ignore").decode("ascii")
    ascii_base = "".join(ch for ch in raw_ascii
                         if ch.isprintable() and ch not in '"\\').strip()
    if not any(ch.isalnum() for ch in ascii_base):
        # 纯中文名 / 纯符号名：ASCII 兜底给 `file` + 英文扩展名（`样例 报告.bin` ⇒ `file.bin`）
        ascii_base = "file"
    ascii_name = ascii_base + (suffix if suffix.isascii() else "")
    encoded = quote(stem, safe="")
    return f'{disposition}; filename="{ascii_name}"; filename*=UTF-8\'\'{encoded}'


# ══════════════════════════════════════════════════════════════════
#  存储
# ══════════════════════════════════════════════════════════════════

def store_root(db_dir: "str | None" = None) -> str:
    """`files/` 根目录（默认跟库同盘：`FLUTE_DATA_DIR` 一改，两者一起挪）。"""
    if db_dir is None:
        import db as _db
        db_dir = _db.DB_DIR
    return os.path.join(db_dir, STORE_DIR)


def abs_path(row, db_dir: "str | None" = None) -> str:
    """行 ⇒ 绝对路径（`rel_path` 越界 ⇒ 空串：库里被改脏时也不去读盘外的东西）。"""
    root = os.path.abspath(store_root(db_dir))
    rel = (row["rel_path"] if not isinstance(row, dict) else row.get("rel_path")) or ""
    path = os.path.abspath(os.path.join(root, rel))
    if not path.startswith(root + os.sep):
        return ""
    return path


def _unlink(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def save_upload(conn: sqlite3.Connection, *, owner_uid: str, name: str, mime: str,
                data: bytes, db_dir: "str | None" = None) -> dict:
    """落盘 + 落库（同一笔上传）。

    顺序是设计 §4.1 定的：**写临时文件 → 算 sha256 → 插行（事务内）→ `os.replace`**。
    `os.replace` 在同一文件系统内是原子的，所以在「行已插、还没 rename」这个瞬间
    崩溃，只会留下回滚后的空库与一个临时文件 —— 不会出现「有行没字节」。

    返回 `{file_id, name, mime, size, sha256, rel_path}`。
    """
    import unified_model

    file_id = unified_model.new_ulid()
    size = len(data)
    sha = hashlib.sha256(data).hexdigest()
    rel_path = f"{time.strftime('%Y%m', time.localtime())}/{file_id}"
    root = store_root(db_dir)
    final = os.path.join(root, rel_path)
    tmp = os.path.join(root, f".tmp-{file_id}")
    os.makedirs(os.path.dirname(final), exist_ok=True)
    started = conn.in_transaction
    try:
        with open(tmp, "wb") as fh:                 # ① 临时文件（同盘 ⇒ rename 原子）
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        if not started:
            conn.execute("BEGIN IMMEDIATE")         # ② 行与字节一起成立
        try:
            conn.execute(
                "INSERT INTO files (file_id, owner_uid, name, mime, size, sha256, rel_path)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (file_id, owner_uid, name, mime, size, sha, rel_path))
            os.replace(tmp, final)                  # ③ 先有字节再提交
            if not started:
                conn.commit()
        except BaseException:
            if not started:
                conn.rollback()
            raise
    except BaseException:
        _unlink(tmp)                                # 任何一步失败都不留半条记录
        raise
    return {"file_id": file_id, "name": name, "mime": mime, "size": size,
            "sha256": sha, "rel_path": rel_path}


def get_file(conn: sqlite3.Connection, file_id: str):
    """`file_id` ⇒ `files` 行（形状不对直接 None，不把用户输入拼进 SQL）。"""
    file_id = (file_id or "").strip()
    if not file_id or len(file_id) > 64:
        return None
    return conn.execute("SELECT * FROM files WHERE file_id = ?", (file_id,)).fetchone()


def public_payload(row) -> dict:
    """对外形状：**不回** `rel_path` / `owner_uid`（磁盘布局与上传者不是客户端要的信息）。"""
    return {
        "file_id": row["file_id"],
        "name": row["name"] or "",
        "mime": row["mime"] or "application/octet-stream",
        "size": int(row["size"] or 0),
        "sha256": row["sha256"] or "",
        "created_at": row["created_at"] or "",
    }


# ══════════════════════════════════════════════════════════════════
#  归属 / 引用
# ══════════════════════════════════════════════════════════════════

def attachment_ids(meta) -> list:
    """`meta.attachments` 里的 `file_id`（形状不合法 ⇒ 空表，**不抛**）。

    读路径（下载判权）必须宽容：一条历史消息的 meta 形状不对，不该让别人的下载
    500。写路径（发送校验）另有严格判据，见 `validate_message_attachments`。
    """
    if isinstance(meta, str):
        meta = unified_messages.parse_meta(meta)
    if not isinstance(meta, dict):
        return []
    items = meta.get("attachments")
    if not isinstance(items, list):
        return []
    ids = []
    for item in items:
        if isinstance(item, dict):
            file_id = str(item.get("file_id") or "").strip()
            if file_id:
                ids.append(file_id)
    return ids


def referencing_conversations(conn: sqlite3.Connection, file_id: str) -> set:
    """引用了该附件的消息所在会话（`file_id` ⇒ `{conversation_id}`）。

    `meta` 是 JSON 文本、没有独立引用表，所以先 `LIKE` 粗筛再 `json.loads` 精确确认。
    `LIKE` 在这里是安全的：`file_id` 是 ULID，字母表是 Crockford Base32
    （`0-9A-Z`，不含 `%` 与 `_`），不会引入通配符。附件极少见，粗筛命中集很小；
    真到量大时再加引用表（只做加法）。
    """
    rows = conn.execute(
        "SELECT unified_conv_id, meta FROM flute_messages"
        " WHERE meta LIKE ? AND meta IS NOT NULL",
        (f"%{file_id}%",)).fetchall()
    found = set()
    for row in rows:
        if file_id in attachment_ids(row["meta"]):
            found.add(row["unified_conv_id"] or "")
    return found


def is_participant(conn: sqlite3.Connection, conversation_id: str, uid: str) -> bool:
    """`uid` 是不是这条会话的两个参与者之一（与会话读接口同一张表、同一口径）。"""
    if not conversation_id or not uid:
        return False
    row = conn.execute(
        "SELECT participant_lo, participant_hi FROM conversations"
        " WHERE conversation_id = ?", (conversation_id,)).fetchone()
    return row is not None and uid in (row["participant_lo"], row["participant_hi"])


def download_verdict(conn: sqlite3.Connection, row, uid: str) -> tuple:
    """两级判据（设计 §4.3 v1）⇒ `(allowed, reason_code)`。

      · `owner_uid == uid` ⇒ 可下（自己的文件，不要求先发出去）
      · 否则：附件**被某条消息引用**，且下载者是那条消息所在会话的参与者 ⇒ 可下
      · 未被引用 + 非 owner ⇒ 403；被引用但不是那些会话的参与者 ⇒ 403

    `reason_code` 只进日志 / 调用方可判读文案，**不进响应体**（不把别人会话 id 泄漏
    给一个本来就无权的人）。
    """
    if row is None:
        return False, "not_found"
    if (row["owner_uid"] or "") == uid:
        return True, "owner"
    conversations = referencing_conversations(conn, row["file_id"])
    if not conversations:
        return False, "unreferenced"
    for conversation_id in conversations:
        if is_participant(conn, conversation_id, uid):
            return True, "participant"
    return False, "not_participant"


# ══════════════════════════════════════════════════════════════════
#  发送侧校验（`POST /api/v1/messages`）
# ══════════════════════════════════════════════════════════════════

def validate_message_attachments(conn: sqlite3.Connection, meta, *, sender_uid: str) -> list:
    """发送前校验 `meta.attachments`（设计 §4.4）。返回归一后的 `files` 行。

    🔴 判据（任何一条不满足 ⇒ 400，**且不落库**）：
      · `meta.attachments` 缺省 / 空表 ⇒ 纯文字消息，一个字不变
      · 形状不合法（不是对象 / 没有 file_id）⇒ 400
      · `file_id` 不存在、或 `owner_uid != 发送者` ⇒ 400（不能引用别人的附件：
        否则等于把别人的文件挂到自己消息上，下载判权会跟着这条消息走）
      · 条数 > 5、合计 > 50MB ⇒ 400，文案写清「上限多少、这次多少」

    校验在调用方的写事务里跑（`BEGIN IMMEDIATE`）：校验过了才能落库，落不进去就
    一定没过 —— 不会出现「消息进了但附件是空的」这种半条记录。
    """
    if meta is None or meta == "":
        return []
    if isinstance(meta, str):
        meta = unified_messages.normalize_meta(meta)
    if not isinstance(meta, dict):
        raise BadRequest("meta 必须是 JSON 对象", code="invalid_meta")
    if "attachments" not in meta:
        return []
    items = meta.get("attachments")
    if items is None:
        return []
    if not isinstance(items, list):
        raise BadRequest("meta.attachments 必须是数组", code="invalid_attachments")
    if not items:
        return []

    limit_count = max_attachments()
    if len(items) > limit_count:
        raise BadRequest(
            f"一条消息最多 {limit_count} 个附件（这次 {len(items)} 个）",
            code="too_many_attachments",
            extra={"max_attachments": limit_count, "count": len(items)})

    rows = []
    total = 0
    limit_total = max_message_attach_bytes()
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            raise BadRequest(f"meta.attachments[{index}] 必须是对象",
                             code="invalid_attachment", extra={"index": index})
        file_id = str(item.get("file_id") or "").strip()
        if not file_id:
            raise BadRequest(f"meta.attachments[{index}].file_id 必填",
                             code="attachment_file_id_required",
                             extra={"index": index})
        row = get_file(conn, file_id)
        if row is None:
            raise BadRequest(
                f"附件 {file_id} 不存在（先 POST /api/v1/files 上传，再引用它的 file_id）",
                code="attachment_not_found", extra={"file_id": file_id})
        if (row["owner_uid"] or "") != sender_uid:
            raise BadRequest(
                "附件不是本账号上传的：只能引用自己上传的文件",
                code="attachment_not_owned", extra={"file_id": file_id})
        total += int(row["size"] or 0)
        rows.append(row)
        if total > limit_total:
            raise BadRequest(
                f"附件合计超过上限 {human_mb(limit_total)}（这次 {human_mb(total)}）",
                code="attachments_too_large",
                extra={"max_bytes": limit_total, "total_bytes": total})
    return rows
