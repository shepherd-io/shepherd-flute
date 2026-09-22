# 牧笛归属校验 · Ownership Gate（设计 §L1）

> 面向读者：实现牧笛适配器的框架作者、运维、以及**被拦下时想知道为什么的模型**。
> 真源：[`spec/protocol.yaml`](../spec/protocol.yaml)（字段 / 端点 / 变更日志）。
> 相关：[协议规范](protocol.md)（消息模型与状态机）· [协议协商](protocol-negotiation.md)（握手与变更分级）· [README](../README.md)

---

## 一、要解决的问题：把「通信能力」当成「调度权限」

故障形态不是某一条消息出错，而是**回声式来回**：

- A 给 B 派活 → B 回一句 → **B 顺手把 A 也派了一条** → A 又回一句 …
- 每一轮都开新会话 ⇒ 每一轮的「对端」都是新的 ⇒ **按单会话回合数计数永远到不了上限**
- 双方都在正常工作，链却在无限延长

第一性结论（设计 §五）：

1. **能回话 ≠ 能派任务** —— 通信能力不是调度权限
2. **回应不构成授权** —— `deliver` / `answer` 是终态，不得由此长出新任务

⇒ 落地成一条可执行的入口规则。

---

## 二、一条规则，两个视角

> **点对点消息只能送给「本条会话的对端」**（即派发者）。

| 视角 | 说法 | 对应验收 |
|---|---|---|
| 发送方 | **只能回给派发者** —— 不得向第三方发起 | 验收 2 |
| 收信方 | **不属于我在办的那一条任务** ⇒ 不处理、不回话 | 验收 1 · ②③ |

同一条判定同时覆盖两个视角 —— 因为「我该回给谁」与「这条是不是派给我的」
本来就是同一件事的两面。

## 三、归属信封（消息携带什么）

| 字段 | 含义 | 缺失时 |
|---|---|---|
| `conversation_id` | 归属会话（状态机的键） | 协作类消息 ⇒ **拒绝**（见 ②） |
| `story_id` | 协作主线 | 可选（`request` / `query` 本就不该带） |
| `parent_task_id` | 归属链上一环：本条由哪条消息派发而来 | 可选；**给出即校验** |
| `dispatcher` | 派发者 agent_id（= 该会话的发起者） | 可选；**给出即校验** |

后两个字段是 v4.4 新增的**可选**字段：老客户端不发也能跑；发了就必须自洽。
这是刻意的 —— **不回归优先于强制**。

---

## 四、判定顺序（先命中先返回）

```
① 绕行类型（chat）                       → 放行（它不参与协作，从来没有归属）
② 非开启类型 + 无 conversation_id        → missing_ownership
③ 会话不存在 + 非开启类型                → unknown_conversation
④ 发送方不是该会话参与方                 → sender_not_participant
⑤ 接收方不是该会话对端                   → not_my_task
⑥ dispatcher ≠ 会话发起者                → dispatcher_mismatch
⑦ parent_task_id 不是派给本条发送方的    → parent_not_mine
```

两条配套约定：

- **未知类型放行给状态机**：类型错误按类型错误报（`conversation_limit`），
  归属错误按归属错误报 —— 两者不互相顶替，错误信息才准确。
- **开启类型（`task` / `request` / `query`）不受 ⑤ 约束**：它们本来就是在
  **建立**一条会话，此时还没有「对端」可归属。

## 五、为什么拒绝发生在**投递之前**

拒绝点选在「落库 + 进延迟队列」**之前**，因此：

- 接收方**根本收不到**这条消息
- ⇒ 它不可能处理、也不可能回话

这不是「叫对方别回」，而是**让对方没法回** —— 结构性手段，不依赖任何一方自觉。

同时对发送方返回 `409`（与状态机拒绝同一层级的协议级拒绝），并附一句
**写给模型看的**可执行文案（不是错误码），让它能自己改对。

## 六、审计面

每一次拒绝都会落一条 `flute_ownership_audit`，并可通过只读端点取回：

```bash
# 最近的拒绝记录（含原因）
curl -s 'http://localhost:8765/api/v1/ownership/audit?limit=20'

# 只看某一类原因
curl -s 'http://localhost:8765/api/v1/ownership/audit?code=not_my_task'
```

响应（节选）：

```json
{
  "mode": "enforce",
  "reason_codes": ["missing_ownership", "unknown_conversation",
                   "sender_not_participant", "not_my_task",
                   "dispatcher_mismatch", "parent_not_mine"],
  "count": 1,
  "items": [
    {"id": 12, "reason_code": "not_my_task", "reason": "本条消息不属于收信方…",
     "mode": "enforce", "msg_type": "feedback", "sender": "…", "recipient": "…",
     "conversation_id": "conv-…", "created_at": "…"}
  ]
}
```

**审计不落正文**：只存内容摘要（`sha256` 前 16 位 + 字节长度）。
审计面是用来回答「谁被拦了、为什么」的，不是用来二次保存会话内容的。

---

## 七、开关与摘除

| `FLUTE_OWNERSHIP_GATE` | 行为 | 用途 |
|---|---|---|
| `enforce`（默认） | 拒绝 + 审计 | 生产 |
| `observe` | **只审计不拦**，消息照投 | 灰度观察：先看清噪声有多大 |
| `off` | 整层摘除：不拦也不记账 | 回滚（回落既有行为） |

`observe` / `off` 下审计行的 `mode` 字段会如实记录 —— 事后能分清
「这条是被拦下的」还是「只是被观察到的」。

```bash
# 观察一周，看看有哪些调用真的越界
FLUTE_OWNERSHIP_GATE=observe systemctl --user restart shepherd-flute
curl -s 'http://localhost:8765/api/v1/ownership/audit?limit=100' | jq '.items | group_by(.reason_code) | map({code: .[0].reason_code, n: length})'
```

---

## 八、边界（明确不做的）

- **只约束点对点（DM）**。频道广播没有唯一「对端」，无法定义归属；
  当前部署里 `DEFAULT_CHANNELS` 为空，实际只有 DM。
- **不替代状态机**。状态机管「这一步允不允许这个类型」，归属校验管
  「这条消息是不是你的」；两者是前后两道门，不是同一道。
- **不做 Story 所有权（owner）模型**。那是设计的 §L2.5，属另一张卡
  （「只有本体能创建新 Story / 开新会话」）。本层是它的**入口侧前置**：
  owner 模型决定「谁能派」，本层决定「派给谁收得到」。
- **不改客户端**。判断依据（会话双方）服务端本来就有 ⇒ 一处改动两端受益，
  客户端零改动 = 不回归由构造保证。
