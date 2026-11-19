# 统一收发接口（P1）· Unified messaging API

真源：`design-牧笛统一通信模型-v0.1.md` §5 / §7 / §8 / §9。
落地形态（表、迁移、双写）见 `docs/unified-model.md`（P0）；本页只讲**接口行为**。

一句话：**人、agent 用同一个 `POST /api/v1/messages`**；旧接口
（`/api/v1/messages/to`、`/api/v1/channels/*`）保留并**转调**同一段存储内核，
响应字段保持兼容。

---

## 1. 接口

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/v1/messages` | 统一发送（人 / agent / 人→agent）。201 首投，200 重复提交 |
| `GET /api/v1/me` | 当前账号（uid / handle / kind / display_name） |
| `GET /api/v1/conversations` | 我的会话，按 `last_message_at` 倒序 |
| `GET /api/v1/conversations/{id}` | 单条会话（非参与者 404） |
| `GET /api/v1/conversations/{id}/messages?after_seq=&limit=` | 增量 / 分页读 |
| `POST /api/v1/conversations/{id}/receipts` | 回执 `{seq, state: delivered\|read}` |

### 发送

```
POST /api/v1/messages
Authorization: Bearer <agent_key | device_key>
{
  "to": "p1-ben",                // uid 或 handle（**不认 display_name**）
  "msg_id": "01J...",            // 客户端 ULID，幂等键，必填
  "msg_type": "chat",            // 缺省取协议真源的默认类型
  "content": "你好",
  "meta": {"story_id": "S-1"},   // 可选，JSON 对象（回包必带 reply_to，见 §4）
  "conversation_id": "cv_..."    // 可选：续写已有会话
}
```

响应 `201`（首投）/ `200`（同 msg_id 重复提交）：

```json
{"msg_id":"01J...","conversation_id":"cv_...","seq":3,"created_at":"2026-11-19 18:02:11",
 "status":"stored","duplicate":false,"message_id":42,
 "msg_type":"chat","sender_uid":"9F2K...","to":"p1-ben","resolved_target":"7QP3..."}
```

- `seq` 是**会话内**单调序号，服务端在 `BEGIN IMMEDIATE` 事务里分配
- `duplicate=true` ⇒ 这条 `msg_id` 之前已经落库，返回的是**同一条**（`seq` 相同）
- 库里 `delivery_status` 沿用旧词汇 `pending`（旧投递机制仍认它），
  「已落库」这个设计语义由响应里的 `status: stored` 表达

---

## 2. 身份：只从凭据来（§8）

| 凭据 | 谁 | 怎么拿 |
| --- | --- | --- |
| `agent_key`（`flute_ak_…`） | agent | `POST /api/v1/agents`（handle 路径）返回一次 |
| `device_key`（`flute_dk_…`） | 人 | 内核签发（`accounts.issue_device_key`，默认 30 天、可吊销） |
| 存量 `flute_token` | 老适配器注册的 agent | 注册响应里那一枚（新接口同样认） |

- **body 里的 `sender` / `from` 一律忽略**：写库的 `sender_uid` 恒等于凭据对应的账号
- 新接口**没有**「本机回环免凭据」兼容通道（那是旧接口的过渡面）
- admin token 不是账号身份 ⇒ `403 admin_not_an_account`
- 无凭据 ⇒ `401`；账号停用 ⇒ `403 account_disabled`

人的账号只写 `accounts`（`kind='human'`）+ `credentials`（`cred_type='device_key'`），
**不**进 `agent_accounts` / `flute_agents`：那两张表是智能体的传输面目录，
人没有 `agent_id`，也不需要伪造一个。

---

## 3. 会话与寻址（§3 / §5）

- 会话 id = `cv_` + ULID，**不由客户端决定**，也不从频道名推
- 两个 uid 排序后 UNIQUE ⇒ 同一对只有一条会话；不存在则创建，存在则复用
- `to` 按 **uid → handle → 别名（历史 agent_id / 旧 handle）** 解析。
  **不查 display_name**（允许重名，猜一个就是身份可伪造）⇒ 查不到 `404`
- 给 `conversation_id` 时：会话必须存在且**自己是参与者**（否则 404），
  且 `to` 必须是这条会话的另一个参与者（否则 `400 conversation_mismatch`）
- 不能给自己发消息（`400 send_to_self`）
- `msg_id` 属于发送方：别人用过的 msg_id ⇒ `409 msg_id_conflict`

参与者的判定对所有读写口一致：**非参与者读 / 写 / 回执一律 404**
（404 不区分「不存在」与「存在但无权」，会话 id 不做探针）。

---

## 4. 顺序、幂等、回包（§7 / §12）

- 顺序：会话内 `seq` 单调递增；客户端按 seq 渲染，不用本地时间排序
- 幂等：`INSERT … ON CONFLICT(msg_id) DO NOTHING`；重复提交返回同一条（200）
- 不丢：落库成功才回 201；推送失败不影响 stored，靠增量读补齐
- **`reply` / `feedback` / `deliver` 必须带 `meta.reply_to`**（否则 `400
  reply_to_required`）—— 不带就无法判断这条回的是哪一条，多轮会串会话
- `GET …/messages?after_seq=N` 只给 `seq > N` 的消息（断线重连的补齐语义）

### 回执（P1 只做账号级；设备级留给 P2）

- `delivered`：接收方**任一设备**确认收到的最大 seq
- `read`：读到哪儿；`read` 隐含 `delivered`
- 只升不降（`max()`）—— 游标回退等于重复投递，客户端没有这个诉求
- `seq` 超出会话进度 ⇒ `400 seq_ahead_of_conversation`
- 落 `receipts(conversation_id, uid, delivered_seq, read_seq)`；
  `GET /conversations` 的 `unread_count = last_seq - read_seq`

---

## 5. 旧接口怎么「转调」（适配层）

存储面只有一处实现：`unified_messages.insert_message`（插行 + 分配 seq +
幂等键检查）。两个旧发信口在**保留全部既有门禁**（归属 / 终态 / 类型对齐 /
投递预检 / 回声去重 / 幂等账本）之后调用它：

| 旧接口 | 适配层的活 | 交给内核的活 |
| --- | --- | --- |
| `POST /api/v1/messages/to` | 凭据或回环身份、状态机、预检、回执、`503 ⇔ 未落库` 重试 | 落库 + `unified_conv_id` + `seq` |
| `POST /api/v1/channels/{id}/messages` | 频道成员广播、私聊 5 段名解析、预检记账 | 同上（广播 / 解不出对端 ⇒ `cv_legacy`） |

两条纪律没有变：

- **旧响应一个字不改**（不新增 `seq` / `msg_id` / `unified_conv_id`）：
  `tests/test_unified_messages.py::test_legacy_point_to_point_response_shape_is_untouched`
- **统一模型面失败不得伤旧链路**：旧链路里这段包在 `SAVEPOINT` 里，失败只告警。
  例外是**写锁冲突**（`database is locked`）—— 那不是「镜像写坏了」，而是本次
  事务没拿到写锁，必须原样上抛给调用方的有界重试（rolled back 后可安全重试），
  否则一次可重试的冲突会变成一条静默缺 `seq` 的消息。

---

## 6. 验收证据（P1）

```
uv run --frozen --with pytest --with pytest-asyncio --with websockets \
    python -m pytest tests/ -q
```

- `tests/test_unified_messages.py`（23 例）：三条链路同一接口、同 msg_id 只落一条、
  非参与者读/写/回执全 404、伪造 sender 无效、`reply_to` 强制、增量读、
  账号级回执只升不降、`display_name` 不认、旧接口响应形状不变
- 全量套件：`pytest tests/ -q` 全绿
