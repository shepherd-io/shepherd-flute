"""外部身份绑定（identity bindings）验收测试。

要回答的问题只有一个：**接入牧笛之前的「这个人」，能不能对上接入之后的 uid？**

钉住的规则：

1. 绑定成立后 `resolve` 给出同一个 uid / handle（不靠 display_name 猜）；
2. 同一外部 id 不能静默改绑到别人（必须显式 allow_move）；
3. 解绑是软删：历史仍在，重绑回同一个人；
4. 一个 uid 可以有多个渠道身份（飞书 + Web），互不干扰；
5. 不存在的账号 / 非法形状一律拒绝 —— 不许悬空绑定。
"""

from __future__ import annotations

import contextlib
import io
import os
import sqlite3
import sys

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import accounts                     # noqa: E402
import db as db_module              # noqa: E402
import identity_bindings as ib      # noqa: E402


@pytest.fixture
def conn(tmp_path, monkeypatch):
    path = str(tmp_path / "flute.db")
    monkeypatch.setattr(db_module, "DB_PATH", path)
    monkeypatch.setattr(db_module, "DB_DIR", str(tmp_path))
    with contextlib.redirect_stdout(io.StringIO()):
        db_module.ensure_schema()
    c = sqlite3.connect(path)
    c.row_factory = sqlite3.Row
    yield c
    c.close()


@pytest.fixture
def human(conn):
    return accounts.create_human_account(
        handle="zhangsan", display_name="张三", conn=conn)


def test_bind_then_resolve_same_person(conn, human):
    got = ib.bind(conn, "feishu", "ou_abc123", human["uid"], label="飞书主号")
    assert got["created"] is True
    hit = ib.resolve(conn, "feishu", "ou_abc123")
    assert hit["uid"] == human["uid"]
    assert hit["handle"] == "zhangsan"
    assert hit["display_name"] == "张三"
    assert hit["label"] == "飞书主号"


def test_rebind_same_uid_is_idempotent(conn, human):
    ib.bind(conn, "feishu", "ou_abc123", human["uid"])
    again = ib.bind(conn, "feishu", "ou_abc123", human["uid"], label="改了备注")
    assert again["created"] is False
    assert again["moved"] is False
    assert ib.resolve(conn, "feishu", "ou_abc123")["label"] == "改了备注"


def test_silently_moving_a_binding_to_another_person_is_refused(conn, human):
    other = accounts.create_human_account(
        handle="lisi", display_name="李四", conn=conn)
    ib.bind(conn, "feishu", "ou_abc123", human["uid"])
    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "feishu", "ou_abc123", other["uid"])
    assert exc.value.code == "already_bound"
    # 显式改绑才允许
    moved = ib.bind(conn, "feishu", "ou_abc123", other["uid"], allow_move=True)
    assert moved["moved"] is True
    assert ib.resolve(conn, "feishu", "ou_abc123")["uid"] == other["uid"]


def test_unbind_is_soft_and_rebind_restores_the_same_person(conn, human):
    ib.bind(conn, "feishu", "ou_abc123", human["uid"])
    assert ib.unbind(conn, "feishu", "ou_abc123") is True
    assert ib.resolve(conn, "feishu", "ou_abc123") is None
    # 行还在（历史可追溯）
    rows = ib.for_uid(conn, human["uid"])
    assert len(rows) == 1 and rows[0]["revoked_at"]
    again = ib.bind(conn, "feishu", "ou_abc123", human["uid"])
    assert again["created"] is False
    assert ib.resolve(conn, "feishu", "ou_abc123")["uid"] == human["uid"]


def test_one_person_two_channels(conn, human):
    ib.bind(conn, "feishu", "ou_abc123", human["uid"])
    ib.bind(conn, "web", "zhangsan", human["uid"])
    assert ib.resolve_uid(conn, "feishu", "ou_abc123") == human["uid"]
    assert ib.resolve_uid(conn, "web", "zhangsan") == human["uid"]
    assert {r["channel"] for r in ib.for_uid(conn, human["uid"])} == {"feishu", "web"}


def test_unknown_account_is_refused(conn):
    with pytest.raises(ib.BindingError) as exc:
        ib.bind(conn, "feishu", "ou_abc123", "AAAAAAAAAAAAAAAA")
    assert exc.value.code == "account_not_found"
    assert exc.value.status == 404


def test_bad_shapes_are_refused(conn, human):
    with pytest.raises(ib.BindingError):
        ib.bind(conn, "Fei Shu", "ou_abc", human["uid"])
    with pytest.raises(ib.BindingError):
        ib.bind(conn, "feishu", "ou abc", human["uid"])
    with pytest.raises(ib.BindingError):
        ib.bind(conn, "feishu", "", human["uid"])
