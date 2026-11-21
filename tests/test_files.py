"""附件能力（上传 / 鉴权下载 / 发送时归属校验）验收测试

覆盖附件能力验收标准的全部可自动断言部分，**全部走真实 HTTP**（服务端契约不能用
import 内部函数来证明），SQLite 只用于核对「没被写脏」：

1. 上传 → 下载往返，`sha256` 一致；`Content-Type` / `Content-Disposition` 按落库记录
2. 边界码：超限 `413`、未鉴权 `401`、缺文件 `400`、非 multipart `400`
3. 归属：非 owner 引用别人的 `file_id` ⇒ `400`（且**不落库**）
4. 下载判权（两级）：未被引用 ⇒ 非 owner `403`；被消息引用后 ⇒ 会话参与者 `200`，
   同会话之外的第三方仍 `403`
5. 附件条数 > 5 / 合计 > 50MB ⇒ `400`，文案写清上限
6. **消息形状不变**：`meta.attachments` 原样返回（列表与字段逐字相同）、
   `flute_messages` 只增一条、`seq` 只推一格
7. `content` 不能为空的既有约束不动（附件不能绕过它）

设计真源：`Obsidian/🎨 设计部/牧笛网页端-附件能力设计方案.md` §四、§八。
"""

import hashlib
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import files as files_module  # noqa: E402  （只核对默认常量；请求一律走 HTTP）

MB = 1024 * 1024
#: 单文件上限（设计 §4.2）。超限用例用它 +1MB。
LIMIT = 25 * MB
#: 合计上限（设计 §4.2）
TOTAL_LIMIT = 50 * MB


def _new_msg_id() -> str:
    return "FIL" + uuid.uuid4().hex.upper()[:22]


def _blob(size: int, seed: int = 0) -> bytes:
    """确定性、带随机感的字节（不用 `os.urandom`：大用例慢，且失败时不可复现）。"""
    pattern = bytes(range(256)) * 4 + f"seed={seed}".encode()
    return (pattern * (size // len(pattern) + 1))[:size]


# ══════════════════════════════════════════════════════════════════
#  multipart 请求（`conftest.FluteClient` 只会 JSON，这里补上传这一种）
# ══════════════════════════════════════════════════════════════════

def _multipart(filename="a.txt", mime="text/plain", data=b"", field="file"):
    boundary = "----flute" + uuid.uuid4().hex
    head = (f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{field}"; '
            f'filename="{filename}"\r\n'
            f"Content-Type: {mime}\r\n\r\n").encode("utf-8")
    tail = f"\r\n--{boundary}--\r\n".encode("utf-8")
    return head + data + tail, f"multipart/form-data; boundary={boundary}"


def _request(client, method, path, *, body=None, token=None, content_type=None,
             timeout=120):
    """裸请求（返回 `(status, raw_bytes, headers)`；错误码不抛，交给用例断言）。"""
    url = f"{client.base}/api/v1{path}"
    request = urllib.request.Request(url, data=body, method=method)
    if content_type:
        request.add_header("Content-Type", content_type)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            return resp.status, resp.read(), resp.headers
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), exc.headers


def _upload(client, token, data, *, filename="a.txt", mime="text/plain"):
    body, content_type = _multipart(filename=filename, mime=mime, data=data)
    status, raw, _ = _request(client, "POST", "/files", body=body, token=token,
                              content_type=content_type)
    return status, (json.loads(raw) if raw else {})


def _download(client, token, file_id):
    return _request(client, "GET", f"/files/{file_id}", token=token)


# ══════════════════════════════════════════════════════════════════
#  fixtures：两个对端 agent（A 上传 / B 是会话对端 / C 是局外人）
# ══════════════════════════════════════════════════════════════════

def _ensure_agent(client, admin_token, handle: str, display: str) -> dict:
    """注册（或接管）一个 agent，拿到它的 `agent_key`。

    用例可能在同一个 session 里重跑（`tests/` 是 session 级共享实例）⇒ 409 时走
    「用 legacy_id 接管既有身份」那条路，与 `test_agent_progress.py` 同一手法。
    """
    status, body = client.post(
        "/agents", {"handle": handle, "display_name": display, "framework": "test"},
        token=admin_token)
    if status == 409:
        status, body = client.post(
            "/agents", {"legacy_id": handle, "handle": handle,
                        "display_name": display}, token=admin_token)
    assert status == 201, (status, body)
    return {"uid": body["uid"], "handle": handle, "key": body["agent_key"]}


@pytest.fixture(scope="session")
def peers(flute, admin_token):
    client, db_path = flute
    return {
        "client": client,
        "db_path": db_path,
        "a": _ensure_agent(client, admin_token, "fl-a", "附件甲"),
        "b": _ensure_agent(client, admin_token, "fl-b", "附件乙"),
        "c": _ensure_agent(client, admin_token, "fl-c", "附件丙"),
    }


def _send(peers, who: dict, to: dict, content: str, meta=None):
    body = {"to": to["handle"], "msg_id": _new_msg_id(), "msg_type": "chat",
            "content": content}
    if meta is not None:
        body["meta"] = meta
    return peers["client"].post("/messages", body, token=who["key"])


def _messages(peers, who: dict, conversation_id: str) -> dict:
    status, page = peers["client"].get(
        f"/conversations/{conversation_id}/messages", token=who["key"])
    assert status == 200, page
    return page


def _count(db, sql: str, params=()) -> int:
    return db.execute(sql, params).fetchone()[0]


# ══════════════════════════════════════════════════════════════════
#  ① 往返：上传 → 下载，sha256 一致
# ══════════════════════════════════════════════════════════════════

def test_upload_then_download_roundtrip_keeps_bytes(peers, db):
    """上传 ⇒ 201 回 `{file_id,name,mime,size,sha256}`；下载 ⇒ 字节逐位相同。"""
    client, a = peers["client"], peers["a"]
    data = _blob(200 * 1024, seed=1)
    digest = hashlib.sha256(data).hexdigest()

    status, uploaded = _upload(client, a["key"], data, filename="笔记.txt",
                               mime="text/plain")
    assert status == 201, uploaded
    assert set(uploaded) >= {"file_id", "name", "mime", "size", "sha256"}
    assert uploaded["name"] == "笔记.txt"
    assert uploaded["mime"] == "text/plain"
    assert uploaded["size"] == len(data)
    assert uploaded["sha256"] == digest

    # 库里只存元信息 + 相对路径；磁盘名是 file_id（不是原名）
    row = db.execute("SELECT * FROM files WHERE file_id = ?",
                     (uploaded["file_id"],)).fetchone()
    assert row is not None and row["owner_uid"] == a["uid"]
    assert row["rel_path"].endswith("/" + uploaded["file_id"])
    assert "笔记" not in row["rel_path"]
    on_disk = os.path.join(os.path.dirname(peers["db_path"]), "files", row["rel_path"])
    assert os.path.isfile(on_disk)
    with open(on_disk, "rb") as handle:
        assert hashlib.sha256(handle.read()).hexdigest() == digest

    status, raw, headers = _download(client, a["key"], uploaded["file_id"])
    assert status == 200, raw
    assert raw == data
    assert hashlib.sha256(raw).hexdigest() == digest
    assert headers.get("Content-Type") == "text/plain"
    assert headers.get("Content-Length") == str(len(data))
    disposition = headers.get("Content-Disposition", "")
    assert disposition.startswith("attachment;")
    assert "filename*=UTF-8''" in disposition
    assert headers.get("X-Content-Type-Options") == "nosniff"


def test_download_headers_follow_recorded_mime(peers):
    """图片 `inline`、其它 `attachment`；svg 即使自称图片也只给 attachment。"""
    client, a = peers["client"], peers["a"]

    status, png = _upload(client, a["key"], _blob(1024, 2), filename="a.png",
                          mime="image/png")
    assert status == 201, png
    status, raw, headers = _download(client, a["key"], png["file_id"])
    assert status == 200
    assert headers.get("Content-Type") == "image/png"
    assert headers.get("Content-Disposition", "").startswith("inline;")

    status, pdf = _upload(client, a["key"], _blob(1024, 3), filename="报告 2026.pdf",
                          mime="application/pdf")
    assert status == 201, pdf
    status, raw, headers = _download(client, a["key"], pdf["file_id"])
    assert status == 200
    assert headers.get("Content-Type") == "application/pdf"
    disposition = headers.get("Content-Disposition", "")
    assert disposition.startswith("attachment;")
    # 中文名走 RFC 5987 的 percent-encoding（ASCII 兜底同时给）
    assert "filename*=UTF-8''%E6%8A%A5%E5%91%8A%202026.pdf" in disposition

    # svg 是「可执行脚本的 XML」：inline 打开等于同源执行口 ⇒ 一律 attachment
    status, svg = _upload(client, a["key"], b"<svg/>", filename="x.svg",
                          mime="image/svg+xml")
    assert status == 201, svg
    status, raw, headers = _download(client, a["key"], svg["file_id"])
    assert status == 200
    assert headers.get("Content-Disposition", "").startswith("attachment;")


# ══════════════════════════════════════════════════════════════════
#  ② 上传侧边界码
# ══════════════════════════════════════════════════════════════════

def test_upload_without_credential_is_401(peers, db):
    client = peers["client"]
    body, content_type = _multipart(data=b"x")
    status, raw, _ = _request(client, "POST", "/files", body=body,
                              content_type=content_type)
    assert status == 401, raw
    assert json.loads(raw)["code"] == "unauthorized"
    assert _count(db, "SELECT COUNT(*) FROM files") == 0

    status, raw, _ = _request(client, "POST", "/files", body=body, token="not-a-key",
                              content_type=content_type)
    assert status == 401, raw


def test_upload_without_file_field_is_400(peers, db):
    """只有普通表单字段（无文件名）⇒ 400，不能拿空部件当文件存下来。"""
    client, a = peers["client"], peers["a"]
    body, content_type = _multipart(filename="", mime="text/plain", data=b"note")
    status, raw, _ = _request(client, "POST", "/files", body=body, token=a["key"],
                              content_type=content_type)
    assert status == 400, raw
    assert json.loads(raw)["code"] == "file_required"
    assert _count(db, "SELECT COUNT(*) FROM files") == 0


def test_upload_non_multipart_is_400(peers, db):
    client, a = peers["client"], peers["a"]
    status, raw, _ = _request(client, "POST", "/files", body=b'{"name":"a.txt"}',
                              token=a["key"], content_type="application/json")
    assert status == 400, raw
    assert json.loads(raw)["code"] == "not_multipart"
    assert _count(db, "SELECT COUNT(*) FROM files") == 0


def test_upload_over_limit_is_413_and_leaves_nothing(peers, db):
    """26MB（上限 25MB）⇒ 413；库里零行、磁盘上**零新增**（尤其不留 `.tmp-*`）。

    磁盘要按「前后差集」判：同一个 session 里别的用例已经落过文件（只有库行会被
    `_drain_state` 清掉），绝对数量不代表这次上传干了什么。
    """
    client, a = peers["client"], peers["a"]
    store = os.path.join(os.path.dirname(peers["db_path"]), "files")

    def _on_disk() -> set:
        if not os.path.isdir(store):
            return set()
        return {name for _, _, names in os.walk(store) for name in names}

    before = _on_disk()
    status, body = _upload(client, a["key"], _blob(LIMIT + 1 * MB, 4),
                           filename="big.bin", mime="application/octet-stream")
    assert status == 413, body
    assert body["code"] == "file_too_large"
    assert body["max_bytes"] == LIMIT
    assert body["size"] > LIMIT
    assert _count(db, "SELECT COUNT(*) FROM files") == 0
    assert _on_disk() - before == set(), "超限上传留下了文件（含临时文件）"


# ══════════════════════════════════════════════════════════════════
#  ③ 下载侧鉴权（两级判据）
# ══════════════════════════════════════════════════════════════════

def test_download_without_credential_is_401(peers):
    client, a = peers["client"], peers["a"]
    status, uploaded = _upload(client, a["key"], b"hello")
    assert status == 201, uploaded
    status, raw, _ = _download(client, None, uploaded["file_id"])
    assert status == 401, raw
    assert json.loads(raw)["code"] == "unauthorized"


def test_non_owner_cannot_download_unreferenced_file(peers):
    """附件没被任何消息引用 ⇒ 只有 owner 能下，别人拿 id 也下不到（403）。"""
    client, a, b = peers["client"], peers["a"], peers["b"]
    status, uploaded = _upload(client, a["key"], b"secret")
    assert status == 201, uploaded

    status, raw, _ = _download(client, b["key"], uploaded["file_id"])
    assert status == 403, raw
    assert json.loads(raw)["code"] == "file_forbidden"

    status, raw, _ = _download(client, a["key"], uploaded["file_id"])
    assert status == 200 and raw == b"secret"


def test_participant_can_download_after_file_is_referenced(peers):
    """引用之后：会话参与者可下（200）；同会话之外的第三方仍 403。"""
    client, a, b, c = peers["client"], peers["a"], peers["b"], peers["c"]
    data = _blob(4096, 5)
    status, uploaded = _upload(client, a["key"], data, filename="pic.png",
                               mime="image/png")
    assert status == 201, uploaded

    status, raw, _ = _download(client, b["key"], uploaded["file_id"])
    assert status == 403, raw                       # 还没发出去：对端下不到

    status, sent = _send(peers, a, b, "[图片] pic.png", meta={"attachments": [
        {"file_id": uploaded["file_id"], "name": "pic.png",
         "mime": "image/png", "size": len(data), "kind": "image"}]})
    assert status == 201, sent

    status, raw, _ = _download(client, b["key"], uploaded["file_id"])
    assert status == 200 and raw == data            # 会话对端：可下

    status, raw, _ = _download(client, c["key"], uploaded["file_id"])
    assert status == 403, raw                       # 局外人：仍然不可下

    status, raw, _ = _download(client, a["key"], uploaded["file_id"])
    assert status == 200                            # owner 永远可下


# ══════════════════════════════════════════════════════════════════
#  ④ 发送时校验（归属 / 条数 / 合计）
# ══════════════════════════════════════════════════════════════════

def test_referencing_someone_elses_file_is_400_and_not_stored(peers, db):
    client, a, b = peers["client"], peers["a"], peers["b"]
    status, uploaded = _upload(client, a["key"], b"mine")
    assert status == 201, uploaded

    status, body = _send(peers, b, a, "偷来的附件", meta={"attachments": [
        {"file_id": uploaded["file_id"], "name": "mine.txt"}]})
    assert status == 400, body
    assert body["code"] == "attachment_not_owned"
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 0


def test_unknown_file_id_is_400(peers, db):
    status, body = _send(peers, peers["a"], peers["b"], "幽灵附件",
                         meta={"attachments": [{"file_id": "01JZZZZZZZZZZZZZZZZZZZZZZZ"}]})
    assert status == 400, body
    assert body["code"] == "attachment_not_found"
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 0


def test_more_than_five_attachments_is_400(peers, db):
    client, a, b = peers["client"], peers["a"], peers["b"]
    items = []
    for index in range(6):
        status, uploaded = _upload(client, a["key"], f"file-{index}".encode(),
                                   filename=f"f{index}.txt")
        assert status == 201, uploaded
        items.append({"file_id": uploaded["file_id"], "name": f"f{index}.txt"})

    status, body = _send(peers, a, b, "六个附件", meta={"attachments": items})
    assert status == 400, body
    assert body["code"] == "too_many_attachments"
    assert body["max_attachments"] == 5 and body["count"] == 6
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 0


def test_attachments_total_over_limit_is_400(peers, db):
    """三个 17MB（每个都合法）合计 51MB > 50MB ⇒ 400（合计是发送时的判据）。"""
    client, a, b = peers["client"], peers["a"], peers["b"]
    items, total = [], 0
    for index in range(3):
        data = _blob(17 * MB, 6 + index)
        status, uploaded = _upload(client, a["key"], data, filename=f"p{index}.bin",
                                   mime="application/octet-stream")
        assert status == 201, uploaded
        total += len(data)
        items.append({"file_id": uploaded["file_id"], "name": f"p{index}.bin"})
    assert total > TOTAL_LIMIT

    status, body = _send(peers, a, b, "太重了", meta={"attachments": items})
    assert status == 400, body
    assert body["code"] == "attachments_too_large"
    assert body["max_bytes"] == TOTAL_LIMIT and body["total_bytes"] > TOTAL_LIMIT
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 0


def test_attachments_cannot_bypass_content_requirement(peers, db):
    """`content 不能为空` 的既有约束不动：只有附件、正文空 ⇒ 400（占位由客户端填）。"""
    client, a, b = peers["client"], peers["a"], peers["b"]
    status, uploaded = _upload(client, a["key"], b"x")
    assert status == 201, uploaded
    status, body = _send(peers, a, b, "   ", meta={"attachments": [
        {"file_id": uploaded["file_id"], "name": "x.txt"}]})
    assert status == 400, body
    assert body["code"] == "content_required"
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 0


# ══════════════════════════════════════════════════════════════════
#  ⑤ 消息形状不变（附件是载荷，不是新消息）
# ══════════════════════════════════════════════════════════════════

def test_message_shape_is_unchanged_with_attachments(peers, db):
    client, a, b = peers["client"], peers["a"], peers["b"]
    first = _upload(client, a["key"], _blob(2048, 7), filename="a.png",
                    mime="image/png")
    second = _upload(client, a["key"], _blob(1024, 8), filename="b.pdf",
                     mime="application/pdf")
    assert first[0] == 201 and second[0] == 201, (first, second)
    attachments = [
        {"file_id": first[1]["file_id"], "name": "a.png", "mime": "image/png",
         "size": first[1]["size"], "kind": "image"},
        {"file_id": second[1]["file_id"], "name": "b.pdf", "mime": "application/pdf",
         "size": second[1]["size"], "kind": "file"},
    ]

    status, sent = _send(peers, a, b, "[图片] a.png", meta={"attachments": attachments})
    assert status == 201, sent
    assert sent["seq"] == 1

    # 一条消息带两个附件 ⇒ 仍然只落一行、seq 只推一格
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 1
    assert _count(db, "SELECT COUNT(*) FROM conversations") == 1

    page = _messages(peers, b, sent["conversation_id"])
    assert page["last_seq"] == 1
    assert len(page["messages"]) == 1
    message = page["messages"][0]
    assert message["msg_id"] == sent["msg_id"]
    assert message["content"] == "[图片] a.png"
    # 原样返回：逐字相同（服务端不重排、不补字段、不删字段）
    assert message["meta"]["attachments"] == attachments

    # 附件不占 seq：再发一条纯文字，seq 就是 2
    status, plain = _send(peers, a, b, "纯文字")
    assert status == 201 and plain["seq"] == 2, plain
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 2

    # 两个附件都还能下（引用它们的消息在，会话参与者可下）
    for item in attachments:
        status, raw, _ = _download(client, b["key"], item["file_id"])
        assert status == 200, item
        assert len(raw) == item["size"]


def test_meta_without_attachments_is_untouched(peers, db):
    """纯文字消息 / 只有别的 meta 键 ⇒ 附件校验完全不动它。"""
    status, sent = _send(peers, peers["a"], peers["b"], "带 meta 的纯文字",
                         meta={"reply_hint": "x", "attachments": []})
    assert status == 201, sent
    page = _messages(peers, peers["b"], sent["conversation_id"])
    assert page["messages"][0]["meta"] == {"reply_hint": "x", "attachments": []}
    assert _count(db, "SELECT COUNT(*) FROM flute_messages") == 1


# ══════════════════════════════════════════════════════════════════
#  ⑥ 默认上限与设计一致（数值漂了要在这里响）
# ══════════════════════════════════════════════════════════════════

def test_limits_match_the_design(monkeypatch):
    monkeypatch.delenv("FLUTE_MAX_FILE_BYTES", raising=False)
    monkeypatch.delenv("FLUTE_MAX_ATTACHMENTS", raising=False)
    monkeypatch.delenv("FLUTE_MAX_MESSAGE_ATTACH_BYTES", raising=False)
    assert files_module.max_file_bytes() == LIMIT == 25 * MB
    assert files_module.max_attachments() == 5
    assert files_module.max_message_attach_bytes() == TOTAL_LIMIT == 50 * MB
    # 环境变量可覆盖（运维旋钮，不是硬编码）
    monkeypatch.setenv("FLUTE_MAX_FILE_BYTES", str(1024))
    assert files_module.max_file_bytes() == 1024
