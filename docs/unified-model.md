# 统一通信数据模型（P0）· Unified messaging data model

真源：`design-牧笛统一通信模型-v0.1.md` §2 / §3 / §4 / §10。
本页只讲**落地形态**（表、列、迁移、双写、对账），设计动机不在这里重复。

一句话：**旧接口行为一个字不改**，库里长出新的一套「账号 + 一对一会话 + 会话内 seq」，
旧接口在写旧表的同时把同一条消息接进新模型；切换前用对账脚本证明零差异。

---

## 1. 表

| 表 | 作用 | 来源 |
| --- | --- | --- |
| `accounts` | 人与智能体同构的账号（`kind` = `human` / `agent`） | `agent_accounts`（`kind='agent'`） |
| `credentials` | 凭据（只存哈希，可单独吊销） | `agent_keys`（`cred_type='agent_key'`） |
| `conversations` | 一对一 会话（`cv_` + ULID，参与者排序后 UNIQUE） | `dm:` 频道 / 消息的参与者对 |
| `device_cursors` | 每设备游标（P2 多设备同步用） | 新建 |
| `flute_messages` | 存量消息表 + 两个**加法列** | 既有表 `ALTER TABLE` |

`flute_messages` 新增：

- `unified_conv_id` —— 指向 `conversations.conversation_id`（`cv_…`）
- `seq` —— **会话内单调递增**，从 1 开始，服务端分配

唯一约束：`UNIQUE(unified_conv_id, seq)`（见 §4 的口径说明）。

---

## 2. 迁移（幂等）

启动时由 `db.ensure_schema()` 自动调用 `unified_model.ensure_unified_schema()`；
也可以单独跑：

```
python scripts/migrate_unified_model.py                 # 默认库
python scripts/migrate_unified_model.py --db /tmp/x.db  # 演练副本
python scripts/migrate_unified_model.py --check         # 只报告，不写库
```

顺序与判据：

1. `accounts` ← `agent_accounts`：`INSERT OR IGNORE` + 漂移修正（值不同才 UPDATE）
2. `credentials` ← `agent_keys`：只搬哈希，`(cred_type, secret_hash)` 唯一
3. `conversations` ← 现有 `dm:` 频道拆参与者对；消息的参与者对再补齐一次
4. `flute_messages` 回填：**只看 `seq IS NULL` 的行**，按 `id` 升序赋 1..N；
   已分配的 seq 永不重算（「无回退」）
5. `conversations.last_seq / last_message_at` 校到消息侧真值（只升不降）

连跑两次，第二次的变更计数**逐项为 0** —— 这是验收项，测试 `test_migration_is_idempotent_second_run_zero_changes` 守着它。

参与者对的判定顺序（迁移与双写同一套函数 `unified_model.resolve_participants`）：

1. 消息自带 `sender_uid` / `target_uid`
2. 否则用 `sender` / `to_name` 走目录解析（uid → handle → 别名 → 唯一 display_name）
3. 否则从 `dm:` 频道名解出对端（3 段与 5 段两种历史形状都认）
4. 都不成立 ⇒ 归 `cv_legacy`（频道广播 / 收件方解析不到 / 极老的空会话）

---

## 3. 双写（应用层，同事务）

| 旧写入口 | 镜像动作 |
| --- | --- |
| `POST /api/v1/messages/to` | `unified_model.try_mirror_message()`（取/建会话 + 分配 seq） |
| `POST /api/v1/channels/{id}/messages` | 同上（私聊频道进对应对；广播进 `cv_legacy`） |
| `accounts.create_account` / `ensure_account_for_legacy_agent` | `try_mirror_account()` |
| `accounts.issue_agent_key` / `rotate_agent_key` | `try_mirror_credential()` / `try_revoke_credentials()` |
| `accounts.set_handle` | `try_mirror_account()` |
| `accounts.create_relation(relation='owner')` | `try_set_owner()`（`accounts.owner_uid`） |

三条纪律：

- **同事务**：镜像写在消息/账号的同一个事务里，回滚时 seq 一并回滚（不留空洞）。
  顺序上必须排在 `add_alias()` 这类**中途 commit** 的调用之前，否则镜像就变成独立事务，
  要在并发下重新抢写锁（实测：20 线程写风暴里会偶发 `database is locked`）。
- **失败不伤主链路**：镜像写包在 `SAVEPOINT` 里，失败只打一行
  `[flute][WARN] 统一模型镜像写失败（主链路不受影响）`，旧接口照常返回。
- **不碰旧列**：`flute_messages.conversation_id`（A2A 状态机会话键）与
  `flute_conversations` 的语义完全不变。

---

## 4. 为什么唯一索引落在 `unified_conv_id` 而不是 `conversation_id`

设计文档写的是 `UNIQUE(conversation_id, seq)`，落地为 `UNIQUE(unified_conv_id, seq)`：

- `flute_messages.conversation_id` 是**存量 A2A 状态机的会话键**：`server.py` 以它
  `JOIN flute_conversations`（重复请求检测），幂等账本也记它。改它的值 = 改旧接口行为。
- 真源要保的性质是「**一条会话内 seq 唯一且从 1 连续**」。承载它的列必须是新模型
  自己的会话键，否则约束只是「碰巧成立」，不能表达不变量。
- 两列并存：`conversation_id` = 旧会话（A2A 会话实例），`unified_conv_id` = 新会话（人/agent 同构的一对一会话）。

---

## 5. 对账（切换前的门）

```
python scripts/verify_unified_model.py --db <库>        # 人读
python scripts/verify_unified_model.py --db <库> --json # 机器读（stdout 只有 JSON）
```

按 **msg_id（`flute_messages.id`）逐条**对齐，任一项不为零 ⇒ 退出码 1：

1. 每条消息都有 `unified_conv_id` + `seq`
2. `unified_conv_id` 指向的会话真实存在
3. 每个会话内 seq 从 1 连续、无重复
4. `conversations.last_seq` / `last_message_at` 与消息侧一致
5. `agent_accounts` ⇒ `accounts`（uid / handle / display_name / `kind='agent'`）
6. `agent_keys` ⇒ `credentials`（同哈希、未吊销）
7. 参与者对有序且唯一（`cv_legacy` 除外）
8. `journal_mode=WAL`

> 报告的「零差异」只有在**扫了 N > 0 条**时才算数：空库的绿是空转的绿。

---

## 6. 验收证据（P0）

- `pytest tests/` 全绿（含 `tests/test_unified_model.py` 15 条）
- 现网库副本（195 条消息）：迁移第一次 `0.00s` 级、第二次零变更；对账零差异
- 合成 4587 条存量消息：迁移 `0.19s`、对账零差异、二次迁移 delta 全 0
- 旧接口 smoke：`/messages/to`、`/channels/*/messages` 响应形状不变；
  WS 连接/投递由既有测试套件覆盖（`test_connection_*`、`test_delivery_*` 全绿）
