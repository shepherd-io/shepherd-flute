#!/usr/bin/env python3
"""牧笛数据库 — SQLite 初始化脚本 · Flute Post Database"""

import sqlite3
import os
import json

# DB path: 独立服务，不依赖 HOME · Independent service, no HOME dependency
# 优先级: FLUTE_DATA_DIR 环境变量 > ~/.shepherd-flute/data > 项目内 data/
_flute_fixed_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
_default_dir = os.path.expanduser("~/.shepherd-flute/data")
if not os.path.exists(_default_dir):
    os.makedirs(_default_dir, exist_ok=True)
DB_DIR = os.environ.get("FLUTE_DATA_DIR", _default_dir)
DB_PATH = os.path.join(DB_DIR, "flute.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS flute_agents (
    agent_id     TEXT PRIMARY KEY,
    display_name TEXT NOT NULL UNIQUE,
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
    delivery_status TEXT DEFAULT 'pending',
    to_name         TEXT DEFAULT '',
    conversation_id TEXT DEFAULT '',
    origin          TEXT DEFAULT '',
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
    created_at      TEXT DEFAULT (datetime('now','localtime')),
    updated_at      TEXT DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_conv_channel
    ON flute_conversations(channel_id, initiator);
"""

DEFAULT_CHANNELS = [
    # v2.2: Public channels removed. Only point-to-point communication.
]


def ensure_schema():
    """Initialize database schema if not exists + migrate existing tables."""
    os.makedirs(DB_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    # Migration: add feedback_count / last_type columns to existing tables
    # (CREATE TABLE IF NOT EXISTS won't alter an existing table).
    _migrate_conversations(conn)
    # Migration: add origin column to flute_messages (human-A2A closed loop).
    _migrate_messages(conn)
    conn.commit()
    conn.close()


def _migrate_conversations(conn):
    """Add missing columns to flute_conversations (v4.1 state machine)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(flute_conversations)").fetchall()}
    if "feedback_count" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN feedback_count INTEGER DEFAULT 0")
    if "last_type" not in cols:
        conn.execute("ALTER TABLE flute_conversations ADD COLUMN last_type TEXT DEFAULT ''")


def _migrate_messages(conn):
    """Add missing columns to flute_messages (origin — return-to-origin closed loop)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(flute_messages)").fetchall()}
    if "origin" not in cols:
        conn.execute("ALTER TABLE flute_messages ADD COLUMN origin TEXT DEFAULT ''")


def seed_channels():
    """Create default channels if they don't exist."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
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
    print(f"[flute] Database initialized: {DB_PATH}")


def get_connection():
    """Get a WAL-mode connection."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn


if __name__ == "__main__":
    init_db()
