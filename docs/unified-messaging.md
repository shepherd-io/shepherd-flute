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

---

## 7. 人类客户端接入（B1）

> 真源：`shepherd-flow/docs/design/web-chat-multi-agent.md` §6 B1。
> 一句话：**人不是另一种 agent**。人是 `accounts` 里 `kind='human'` 的一行 + 一枚
> `device_key`，走**同一个** `POST /api/v1/messages`、**同一条** WS —— 只有凭据和
> 目录位置不同：人不在 `/api/v1/agents`（那是智能体的传输面目录），人在
> `/api/v1/accounts`。

### 7.1 建人 —— `POST /api/v1/accounts`

鉴权：**admin token 或邀请码**（与 `POST /api/v1/agents` 同一套；
`Authorization: Bearer <admin>`，或 body 里带 `invite`）。

```json
{
  "kind": "human",
  "uid": "K8PMERMPYZXYYW9S",     // 必填：内核身份账本铸的 16 位 uid
  "handle": "mumuian",           // 必填：^[a-z0-9][a-z0-9-]{2,31}$
  "display_name": "牧羊人",       // 必填（允许重名）
  "owner_uid": ""                // 可选：归属，不参与鉴权
}
```

- `201` ⇒ `{uid, handle, display_name, kind: "human", status, created_at, adopted: false}`
- **幂等**：同一个 `uid` 再注册 ⇒ `200` + `adopted: true`，**不新建第二行**，
  handle/display_name **以既有账号为准**；调用方给的候选值不一致时回
  `handle_ignored` / `display_name_ignored`（不静默改人家的名字）
- `400 uid_required`：`kind='human'` 没带 uid —— 牧笛**不给人自铸 uid**
- `400`：uid 形状不合格（不是 16 位 Crockford Base32）
- `409 uid_kind_conflict`：这个 uid 已经是 agent（一个号只能有一种 kind）
- `409`：handle 被别人占了
- `kind='agent'`（缺省）⇒ 与 `POST /api/v1/agents` **同一段实现**（老路径逐字不变）

人的账号只写 `accounts`；**不**进 `agent_accounts` / `flute_agents`
—— 人没有传输面的 `agent_id`，也不需要伪造一个。

### 7.2 签人类凭据 —— `POST /api/v1/accounts/{uid}/device-keys`

鉴权：admin token / 邀请码，**或该账号自己**已有的有效 `device_key`（换设备）。

```json
{"label": "web", "ttl_days": 30}   // ttl_days 缺省 30；0 = 不过期
```

```json
{
  "uid": "K8PMERMPYZXYYW9S", "handle": "mumuian", "kind": "human",
  "device_key": "flute_dk_…",     // 🔴 明文只在这里出现这一次
  "key_id": "9f2b1c0d4e77",       // 凭据哈希前 12 位（可公开，吊销时用它）
  "label": "web",
  "created_at": "2026-11-21 12:00:00",
  "expires_at": "2026-12-21 12:00:00"   // 空串 = 不过期
}
```

- 库里只有 `credentials.secret_hash`（sha256），**明文永不落库**
- 只签给 `kind='human'`：给 agent 签 ⇒ `400 not_a_human_account`（agent 走 `agent_key`）
- 有效期判据只有一处：`unified_messages.account_for_credential`
  （过期的 key 与错 key 一样 ⇒ `401`）

管理已签的 key：

```
GET    /api/v1/accounts/{uid}/device-keys             # 清单（key_id/label/时间/active，无明文）
DELETE /api/v1/accounts/{uid}/device-keys/{key_id}    # 吊销这一把
DELETE /api/v1/accounts/{uid}/device-keys             # 吊销全部（「笔记本丢了」）
```

吊销 = 置 `credentials.revoked_at`，**行不删**（审计面要能回答「这把 key 什么时候失效」）。
被吊销 / 过期的 key 立刻失效（`401`），已在 WS 上的连接也不再有意义 —— 重连时握手即被拒。

### 7.3 用 device_key 发消息（与 agent 完全同一套接口）

```
POST /api/v1/messages
Authorization: Bearer flute_dk_…
{"to": "<agent 的 uid 或 handle>", "msg_id": "01J…", "msg_type": "chat", "content": "你好"}
```

落库的 `sender_uid` **恒等于凭据对应的 uid**（body 里的 `sender` / `from` 一律忽略）。
人 → agent 时，牧笛按 uid 分桶推给该 agent 的 WS；agent 回复落**同一条会话**，
人按 `GET /api/v1/conversations/{id}/messages?after_seq=` 增量拉。

### 7.4 挂 WS（人也是「一台设备」）

```
wss://<host>:<ws_port>/ws?token=flute_dk_…&device_id=web-<会话 id 前 8 位>
```

- 握手认三类凭据，`device_key` 是其中一类（与 HTTP 面同一套判据，**不新开认证路径**）
- 人没有 `agent_id` ⇒ 投递/游标按 **uid** 分桶；`device_id` 由客户端自己起名
  （`^[A-Za-z0-9_.:@-]{1,64}$`），不带就是 legacy 单设备模式
- 首帧 `connected.data` 里 `uid` / `device_id` / `devices` / `multi_device`
  是加法键，老客户端只读自己认识的键
- 重连后用 `{"type":"sync","cursors":{"cv_x":12}}` 补齐，或直接走 HTTP
  `?after_seq=`（人一般只有一台设备，两种都行）
- **帧的形状**与 HTTP payload 同一份（`message_payload()`）：键表、废弃别名、
  `replayed` 的含义、以及「补发只补对端」见 `docs/ws-message-frames.md`

### 7.5 目录：`/agents` 与 `/accounts` 的分工

```
GET /api/v1/agents                     # 智能体联系人（只读）：uid/handle/display_name/online
GET /api/v1/accounts?kind=&status=     # 身份目录（人 + agent 同表）
GET /api/v1/accounts/{uid|handle}      # 单个账号
```

- `/agents` 只列**活 agent**（`accounts.kind='agent'` 且 `status='active'`）；
  `online` 取 `flute_connections`，`protocol` 仍是原有的协商状态（旧键未动）
- 人**不出现在** `/agents` 里（不是联系人）；要查人在 `/accounts`
- `/accounts` 每一行也带 `agent_id`/`online`（人恒为 `""`/`false`）

### 7.6 验收证据（B1）

```
uv run --frozen --with pytest --with pytest-asyncio --with websockets \
    python -m pytest tests/test_human_accounts.py -q     # 17 例
```

覆盖：human 建号 / 幂等接管（不产生第二行）/ uid 形状 400 / 缺 uid 400 /
agent uid 撞 409 / 无凭据 403；device_key 一次性明文 + 只落哈希 + 默认 30 天
+ `ttl_days=0` 不过期 + 错 key 401 + 过期 401 + 吊销 401（单选与全量）+
用它发消息 `sender_uid` 就是该 uid；`/agents` 不含人、`/accounts` 有人在。
