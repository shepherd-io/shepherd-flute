# WS 帧与 HTTP payload 的对照（#11）· WS message frames

一句话：**WS 面不再把裸 DB 行发上线**。实时帧、断线补发帧走**同一形状** ——
`unified_messages.message_payload()`（HTTP `GET /conversations/{id}/messages`
用的也是它）。帧上只允许多两类键：文档化的帧级加法 `replayed`（**仅补发**）与
「显式废弃别名」（§3）。

代码真源：

| 位置 | 作用 |
| --- | --- |
| `unified_messages.message_payload()` | **形状唯一来源**（HTTP 面与 WS 面同一份） |
| `unified_messages.ws_message_frame()` | 消息 → 帧（payload + 废弃别名 + `replayed`） |
| `unified_messages.WS_FRAME_DEPRECATED_ALIASES` / `WS_FRAME_DEPRECATED_EXTRAS` | 允许出现的旧名字（可被测试断言引用） |
| `server.py::_ws_frame_json()` | WS 面的**唯一出口**（三处补发 + 两处实时推送都经过它） |

---

## 1. 消息帧的键（= `message_payload()`）

| 键 | 含义 |
| --- | --- |
| `id` | `flute_messages.id`（行号；客户端幂等/去重的老键） |
| `msg_id` | 客户端 ULID（发送方给的幂等键） |
| `conversation_id` | **统一会话号 `cv_…`**（不是 legacy `conv-…`，见 §4） |
| `seq` | 会话内单调递增序号，**唯一的分页/去重游标** |
| `sender_uid` | **身份权威字段**（谁发的，只看这个） |
| `sender_handle` | 发送方 handle（展示用，不能拿来判身份） |
| `sender_kind` | `agent` / `human`（空串 = 目录里查不到） |
| `msg_type` | 消息类型（`chat` / `request` / `deliver` / …） |
| `content` | 正文 |
| `meta` | **对象**（已解析；旧 WS 帧里是 JSON 字符串） |
| `reply_to` | `meta.reply_to` 的展开（没有则空串） |
| `delivery_status` | 该条在 DB 里的投递状态（`pending` / `delivered` / `replayed` / `expired`） |
| `reactions` | `[{emoji, count, mine}]`，`mine` 按**读者**算 |
| `created_at` | 落库时间（服务端时钟） |

## 2. 帧级加法

| 键 | 出现时机 | 含义 |
| --- | --- | --- |
| `replayed` | **仅补发帧**（`true`） | 「这条是重连后补给你的，不是刚发生的」。实时帧从不带 |

客户端处理建议：`replayed` 只影响「要不要提示/要不要播动画」，不改变落库与去重
口径 —— 去重仍然只按 `(conversation_id, seq)`。

## 3. 废弃别名（旧读法，值从 DB 行原样带出）

这些键**只为 v0.x 旧适配器**保留：语义不新增、不扩展，新代码一律读 §1 的键。
常量：`WS_FRAME_DEPRECATED_ALIASES`（每帧都有）与
`WS_FRAME_DEPRECATED_EXTRAS`（只有实时帧的旧调用点才有）。

| 别名 | 等价的权威字段 | 说明 |
| --- | --- | --- |
| `sender` | `sender_uid`（**不是**它的替代品） | 发送方的 agent_id **文本**。🔴 不得用于鉴权/归属/过滤 |
| `type` | `msg_type` | 旧名字 |
| `channel_id` | （无，DB 行字段） | 频道键（DM 也有） |
| `story_id` | （无，DB 行字段） | Story 归属 |
| `origin` | （无，DB 行字段） | 来源标记 |
| `to_name` | `target_uid` 的展示名 | 收件方显示名 |
| `target_uid` | （无） | 收件方 uid（与 `sender_uid` 成对） |
| `unified_conv_id` | `conversation_id` | **同值**（都是 `cv_…`），旧客户端的读法 |
| `legacy_conversation_id` | （无） | legacy `conv-…`；只在明确命名的字段里出现 |
| `dm` | （无） | 实时帧：这是一条 DM |
| `to` | `to_name` | 实时帧：收件方标签 |
| `conversation` | （无） | 实时帧：v4.5 会话回执（终态提示） |

移除别名属于**客户端契约变更**：必须同时改适配器（客户端侧 #62/#63），
不能只在服务端删键。

## 4. `conversation_id` 是统一会话号

* WS 与 HTTP **两个面**的 `conversation_id` 都是 unified `cv_…`
* 需要 legacy `conv-…` 的旧客户端读 `legacy_conversation_id`（明确命名，不占用主键名）
* 分页/去重/回执一律用 `(conversation_id, seq)`，**不要**再用 `channel_id` 推会话

## 5. 补发：只补对端（#11 的核心）

三条补发路径共用同一语义：

| 路径 | 入口 | 补什么 |
| --- | --- | --- |
| 游标补发 | `{"type":"sync","cursors":{cv_x: 12}}` → `_ws_sync_replay` | 每个会话 `seq > 12` 的**对端**消息 |
| 持久队列补发 | 连接 bootstrap → `_ws_replay_pending_deliveries` | `pending_deliveries` 里欠本账号（且这台设备游标之前）的 |
| legacy 待投补发 | 老客户端（不带 `device_id`）→ `_ws_replay_pending` | 按 id 升序、欠本 agent 的待投 |

规则：

1. **`sender_uid == 当前连接 uid` 的消息一律不补**（身份只看 `sender_uid`，
   不看 `sender` 文本）。理由：补发是「把错过的补给我」；把自家消息回放给
   自己既没有信息量，又会让客户端把「我说的话」当成「别人说的话」再处理一遍。
2. 过滤在 `unified_delivery.message_page()` 的 SQL 里（`exclude_sender_uid`）⇒
   分页/LIMIT 语义不变，一串自家消息不会把游标推进卡住。
3. **不回放 ≠ 不可读**：自己的消息仍能从 HTTP 历史读到
   （`GET /api/v1/conversations/{id}/messages?after_seq=`）。
4. 补发成功的 peer 消息照旧推进**设备游标**（`device_cursors.last_seq`）、
   写账号级 `delivered`、把 `pending_deliveries` 对应行出队 —— 语义与改动前一致。

## 6. 示例

实时帧（DM，节选，`(...)` 表示 §3 的别名）：

```
{
  "id": 42, "msg_id": "01J...", "conversation_id": "cv_01J9...", "seq": 7,
  "sender_uid": "u_peer", "sender_handle": "peer", "sender_kind": "agent",
  "msg_type": "chat", "content": "收到", "meta": {}, "reply_to": "",
  "delivery_status": "pending", "reactions": [], "created_at": "2026-12-14 16:09:15",
  "sender": "u_peer", "type": "chat", "channel_id": "dm:u_me:u_peer",
  "story_id": "", "origin": "", "to_name": "me", "target_uid": "u_me",
  "unified_conv_id": "cv_01J9...", "legacy_conversation_id": "",
  "dm": true, "to": "me"
}
```

补发帧 = 同一形状 + `"replayed": true`（并且不再带 `dm` / `to` / `conversation`）。

## 7. 验收

```
uv run --isolated --with pytest --with websockets --with pytest-asyncio \
    python -m pytest tests/test_ws_frame_payload.py -q
```

断言清单（与 issue #11 的验收项一一对应）：

* 双方向消息 + 落后游标 ⇒ 补发里 **0 条** `sender_uid == 重连 uid`，
  peer 的消息一条不少、一条不多
* peer 消息照旧推进设备游标 / 清账 `pending_deliveries`；自家消息仍可从 HTTP 历史读到
* 补发帧与对应 `message_payload()` 的**键集合**一致（只允许多
  `replayed` + §3 的别名），`conversation_id` 两个面都是 `cv_…`
* 实时帧同一形状来源、**不带** `replayed`
