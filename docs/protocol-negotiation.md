# 牧笛协议协商与变更分级 · Protocol Negotiation & Change Classification

> 面向读者：实现牧笛适配器的框架作者、运维（看 `/api/v1/agents` 的人）。
> 真源：[`spec/protocol.yaml`](../spec/protocol.yaml)（类型集 / 字段 / 状态机 / 端点 / 传输）。
> 一句话：**协议知识只写一处**，适配器与人都从服务端问，不要各自维护一份。
>
> 相关：[协议规范](protocol.md)（消息模型与状态机）· [README](../README.md)（快速开始）
>
> 本文即协商模型的**对外说明**：握手 / 差集回算 / 变更分级 / 投递预检 / 诊断。

---

## 一、为什么需要协商

牧笛的类型集与状态机会变（例如 `done` 改名 `deliver`、新增 `request`）。
过去这种变更靠**人记得通知每一只羊**；忘了一个，故障形态是：

- 发送方**看起来发成功了**（HTTP 201 / 投递无异常）
- 接收方**静默丢弃**（适配器的类型白名单里没有这个类型）
- 双方都不报错，直到有人发现「这条消息怎么没人回」

**根因不是某只羊的适配器旧**，而是「谁知道全集」这件事没人负责。协商机制把它
交给唯一有资格的一方 —— 服务端。

---

## 二、握手：首帧 hello，客户端回 hello_ack

### 服务端 → 客户端（连接首帧，挂在既有 `connected` 帧里）

```json
{
  "event": "connected",
  "data": {
    "agent_id": "hermes:me",
    "display_name": "agent-a",
    "protocol_version": "4.3.0",
    "contract_fingerprint": "sha256:39a7ed...",
    "hello": {
      "protocol_version": "4.3.0",
      "message_types": [{"name": "request", "tolerance": "strict", "breaking": true, "...": "..."}],
      "state_machine": {"openers": ["task", "request", "query"], "transitions": {...}, "feedback_limit": 3},
      "deprecated_aliases": [{"alias": "done", "canonical": "deliver", "since": "4.3.0"}],
      "required_fields": ["to", "content"],
      "contract_fingerprint": "sha256:39a7ed...",
      "handshake": {"ack_event": "hello_ack", "status_event": "protocol_status"}
    }
  }
}
```

> ⚠️ **兼容性红线**：`hello` 必须挂在既有 `connected` 帧内，**不能**另发一帧新
> `event`。既有适配器对「未知 event 帧」会退化成「缺 type 的 chat」去解析，
> 单独发帧等于给线上网关制造假消息。
> - Hermes：`msg_id = msg.get("id", 0)` → 首帧没有 `id` → 早退
> - Shepherd：`data.get("event") == "connected"` → continue

### 客户端 → 服务端

```json
{"event": "hello_ack", "data": {
  "adapter_name": "hermes",
  "adapter_version": "1.2.0",
  "protocol_version": "4.3.0",
  "contract_fingerprint": "sha256:39a7ed...",
  "claimed_types": ["chat", "task", "request", "feedback", "reply", "deliver", "query", "answer"]
}}
```

嵌套形态（带 `event`/`data`）与扁平形态（直接给字段）都接受。**不握手不是错误**
（老客户端），服务端只在 `/api/v1/agents` 里把它记成 `unnegotiated`。

---

## 三、差集由服务端回算

客户端**不需要**自己比对类型集（那等于让每只羊各写一份协议知识）。服务端算完
回报：

```json
{"event": "protocol_status", "data": {
  "status": "breaking",
  "server_version": "4.3.0", "adapter_version": "1.0.0",
  "missing_types": ["deliver", "request"],
  "extra_types": [],
  "change_class": "L2",
  "responsibility": "adapter",
  "fix_hint": "你的牧笛适配器与当前契约存在破坏性变更（L2），缺失类型 [...]。该变更落在客户端已使用路径上：跑得通但可能算错，必须硬失败，不得静默降级。修复：升级适配器，或调 /api/v1/diagnose 取差异清单与手工修改点。",
  "session_injection": "[flute-adapter] status=breaking server=4.3.0 adapter=1.0.0 missing=[...] extra=[] undeliverable=0",
  "diagnose_url": "/api/v1/diagnose?adapter=hermes&version=1.0.0"
}}
```

`status` 只有五个取值，**全部由服务端算完给出**（适配器不再自己判断谁该升级）：

| `status` | 含义 | 客户端该做什么 |
|---|---|---|
| `ok` | 契约一致，或仅无关紧要的差异（L0） | 什么都不用做 |
| `adapter_stale` | 客户端缺类型或契约落后（L1） | 降级续跑；用到新能力时精确报错，择机升级 |
| `server_stale` | 客户端自称支持、服务端不认识 | **是服务端旧了** —— 升级服务端，客户端可走兜底 |
| `breaking` | 破坏性变更命中客户端已用路径（L2 / L3） | 硬失败 / 强制兜底 + 告警，**不得静默降级** |
| `unnegotiated` | 没握手的老客户端 | 按旧行为照常，不报错 |

取值域与「定级 → 状态」查表都写在真源 `negotiation` 段里（`GET /api/v1/protocol`
的 `negotiation` 字段可直接取用），实现里**没有第二份枚举**。

**两个方向都要报**：

| 字段 | 含义 | 责任方向 |
|---|---|---|
| `missing_types` | 服务端有、客户端没声明支持 | 客户端（适配器旧了） |
| `extra_types` | 客户端自称支持、服务端没有 | **服务端**（服务端旧了） |

只报 `missing_types` 会让责任方向永远指向客户端；`extra_types` 是服务端自我暴露
的通道（客户端比服务端新时，正确动作是升级服务端，不是让客户端降级）。

`session_injection` 是一行可直接塞进 LLM 会话上下文的文本 —— 智能体不必靠排查
才知道自己的适配器旧了。

---

## 四、变更分级 L0 / L1 / L2 / L3

判定顺序（先命中先返回）：

| 级别 | 名称 | 判定条件 | 正确动作 |
|---|---|---|---|
| **L0** | 一致 | 指纹相同 | 静默，不做任何提示 |
| **L1** | 扩展 | 指纹不同，但客户端类型集 ⊆ 服务端，且无 `breaking` 命中 | 无需动作（新增能力不影响旧客户端） |
| **L2** | 语义变更 | `breaking: true` 的条目落在客户端**已使用**的路径上 | 升级适配器（跑得通但可能算错 / 漏收） |
| **L3** | 结构变更 | 端点或传输变更（`endpoints` / `transport` 参与指纹） | 改接入方式（连接方式本身变了） |

> `breaking: true` 用于标记「缺失会让下游**发得出去、对方收不到 / 算错**」的条目。
> 例：`deliver`（交付结果）与 `request`（新需求）都是 `breaking: true`，
> 所以缺它们的旧适配器定级 L2，而不是 L1。
>
> `version` 只是人类可读标签；**判定一律看 `contract_fingerprint`** —— 只改注释
> 或文档不会让指纹变。

### 定级 → 状态（`change_class` ↔ `status`）

定级回答「这次服务端改了什么」，状态回答「对端该做什么」；后者由前者加差集证据
合成，表在真源 `negotiation.change_class_status` 里：

| 定级 | → `status` | 触发条件 |
|---|---|---|
| **L0** | `ok`（指纹一致时）／ `adapter_stale`（客户端少声明了类型） | 契约无变化；差异只在客户端的能力声明 |
| **L1** | `adapter_stale` | 扩展性差异：老路径可用 → 降级续跑 |
| **L2** | `breaking` | `breaking` 条目落进客户端已使用路径 → 硬失败 |
| **L3** | `breaking` | 端点 / 传输结构变更 → 强制兜底 |

判定优先级（先命中先返回，真源 `negotiation.status_precedence`）：
`unnegotiated` → `breaking` → `server_stale` → `adapter_stale` → `ok`。

- **破坏性优先于归因**：即使客户端同时「多出类型」，L2 / L3 也报 `breaking`，
  不会被降级成「服务端旧了」—— 硬失败的策略不能被归因问题掩盖。
- **证据优先于标签**：指纹一致（L0）但客户端少声明了类型，仍报 `adapter_stale`，
  不假装能力齐了。

---

## 五、投递能力预检（价值最高的一项）

**发送前**用接收方自己声明的 `claimed_types` 校验：

- 接收方**未协商**（从未连接 / 连接但不回 ack）→ 不知道能力 → **宽容**，保持旧行为
- 接收方已声明**含**该类型 → 正常投递
- 接收方已声明**不含**该类型：
  - 该类型 `tolerance: strict` → **拒绝投递**，HTTP 409 立刻回报发送方「对方收不到」
    （错误码 `undeliverable_type`，带 `recipient` / `recipient_missing_types` / `fix_hint`；
    且**不落库、不建会话** —— 对方修好后原样重发即可）
  - 该类型 `tolerance: legacy` → **照投**（老路径必须继续通）+ **记账**

**「含不含」按覆盖集判定，不按字面量**（真源 `covered_types`：声明主名即覆盖其别名
`deliver ⇒ 也认 done`）。预检、握手差集、账目收敛三处**必须是同一套语义** —— 各判各
就会出现自相矛盾：`/agents` 说 `status=ok missing=[]`，同时却给发送方发
`delivery_advisory` 并记一笔账。

频道广播是例外：**不能因为一个成员旧就把全员的消息拒掉**。广播照发，只把
「这几位 strict 成员收不到」放在 `delivery_advisory` 里回执提醒发送方。

```json
{"delivery_advisory": {"msg_type": "request", "recipients": ["peer:107"],
                       "strict_refused": true, "note": "广播已发出，但以下成员...收不到..."}}
```

---

## 六、宽容但记账

历史类型（`tolerance: legacy`）**不拒绝**，但服务端把「该类型该客户端不支持」记一笔
（`flute_adapters.undeliverable`，计数形式）：

- 出现时机：投递预检判定 `legacy` 且接收方未声明支持该类型
- 用途：下次该客户端握手时，计数进 `protocol_status.undeliverable` 与会话注入报告
  （`undeliverable=N`），运维在 `/api/v1/agents` 也能看到
- 收敛：客户端声明支持该类型后，这笔账**自动划掉**（不留历史噪音）。收敛也按覆盖集
  判定 —— 声明主名 `deliver` 就等于声明了别名 `done`，那笔 `done` 的账同时划掉
  （否则握手报告说「不缺类型」，账上却永远留着一条，又是一处自相矛盾）

---

## 七、诊断与可见性

### `GET /api/v1/diagnose?adapter=<name>&version=<v>`

给**一只羊**一次问清「我缺什么、怎么修」，避免每只羊重复付一次定位成本：

```json
{
  "adapter": "hermes", "adapter_version": "4.1.0",
  "server_protocol": "4.3.0", "basis": "claimed_types",
  "missing_types": ["deliver", "request"],
  "conformance_cases": [{"name": "new_conversation__request", "expect": "allowed", "...": "..."}],
  "fix_options": [
    {"kind": "upgrade", "target": "hermes", "min_version": "1.2.0", "text": "升级适配器到 >= 1.2.0（推荐）"},
    {"kind": "manual", "file": ".../gateway/platforms/flute.py", "line": 74,
     "marker": "_FLUTE_TYPES = frozenset({", "text": "手工修改：... 的类型白名单补 \"deliver\", \"request\""},
    {"kind": "fallback", "text": "暂时改走兜底通道（CLI 或 MCP 或 REST）继续投递"}
  ]
}
```

`fix_options` 里的 `manual` 项**精确定位到文件行号**（靠 `search` 模式在白名单源码里
找锚点），所以「手工修改点」不是一句泛泛的提示。

**「已握手实测为准」只认版本一致的那条**：`?adapter=hermes&version=4.1.0` 只在有
`hermes@4.1.0` 的客户端当前协商过时才用它的实测声明；否则退回按版本回算。否则会出现
「拿 4.3 的能力回答 4.1 的提问」，而且答案随「此刻谁在线」而变。返回里的
`negotiated` / `negotiated_agent_id` / `basis`（`version` 或 `claimed_types`）说明本次
用的是哪一路依据。

定位靠本机环境变量（公开真源里不写死绝对路径）：

```bash
export HERMES_AGENT_HOME=/path/to/hermes-agent        # Hermes 适配器目录
export SHEPHERD_FLOW_HOME=/path/to/shepherd-flow      # Shepherd 适配器目录
```

未配置时不会猜路径 —— `manual` 项退化为「按 `search` 字段自己检索」，其余建议照常。

### `GET /api/v1/agents`

每个 agent 的 `protocol` 字段暴露 `adapter_name` / `adapter_version` /
`contract_fingerprint` / `status` / `change_class` / `missing_types` / `extra_types` /
`undeliverable` —— 运维界面一眼看出**谁该升级**。

```json
{"agent_id": "smoke:old", "protocol": {"adapter_name": "hermes", "adapter_version": "1.0.0",
  "status": "breaking", "change_class": "L2", "missing_types": ["deliver", "request"],
  "undeliverable": {}}}
```

`status` 取值即上方五个（真源 `negotiation.status_values`）。

### CLI

```bash
flute protocol                       # 打印服务端真源（类型集 / 状态机 / 指纹）
flute diagnose -a hermes -v 4.1.0    # 差异清单 + conformance 用例 + 修复项
```

---

## 八、契约指纹与「一处改，四处同步」

`spec/protocol.yaml` 是协议唯一真源，指纹对以下五项做规范化 sha256：
`message_types` · `deprecated_aliases` · `fields` · `state_machine` · `endpoints` · `transport`。

改完真源后跑生成器，四个消费者同步：

```bash
python3 scripts/gen_protocol_artifacts.py          # 重新生成派生产物
python3 scripts/gen_protocol_artifacts.py --check  # 漂移检查（CI / 提交前）
```

| 消费者 | 产物 |
|---|---|
| 服务端校验 | `protocol_spec.py` 读 `spec/protocol.yaml` |
| CLI choices / help | `flute send --type` 的 choices 与 help |
| MCP 工具 schema | `spec/derived/mcp_tool_schema.json` |
| conformance 用例 | `spec/derived/conformance_cases.json` |

手工别改派生文件 —— 测试 `test_derived_artifacts_match_the_checked_in_files` 会拦下来。

**「类型清单只允许存在一份」**：仓库里任何产品代码（`server.py` / `db.py` /
`protocol_spec.py` / `cli/flute` / `scripts/`）都不得自带第二份手写类型表，
也不得手写「哪些类型会关闭会话」「哪个类型绕过状态机」「缺省类型是什么」——
这些一律从真源派生（`ProtocolSpec.closing_types()` / `.is_bypass()` /
`.default_message_type()` / `.cli_choices()`）。守卫测试
`test_no_handwritten_type_list_residue` 会在产品代码某行出现 ≥3 个带引号的
类型名时直接失败 —— 上一版就是 CLI 里那份硬编码列表漏改才出的事。

**协议状态也同理**：`negotiation.status_values` 是 `status` 的唯一取值域，
`negotiation.change_class_status` 是「定级 → 状态」的唯一映射；代码里只做查表
（`ProtocolSpec.resolve_status()`），守卫测试
`test_status_vocabulary_has_exactly_one_definition` 会把复活的旧取值拦下来。
运行时可从 `GET /api/v1/protocol` 的 `negotiation` 字段整段取走，适配器不必抄。
`negotiation` 段**不参与指纹**（指纹只覆盖上面六项），所以调整取值域或映射不会
让所有适配器瞬间变成「L0 以外的差异」。

---

## 九、老客户端怎么退化（不得报错）

| 情形 | 服务端行为 |
|---|---|
| 从未连接 | 完全旧行为；投递不预检、不带 advisory |
| 连接但不回 `hello_ack` | 旧行为照旧；`/api/v1/agents` 记 `status=unnegotiated`、`negotiated=false`、`fix_hint` 给运维一句可读说明 |
| 握手但没带 `claimed_types` | **不假装正常**：记为缺全部类型且版本未知 → 保守定级 L3 → `status=breaking`，否则又回到「两头都软」 |
| 重连未握手 | 上一次的能力声明作废（`claims_active=0`），历史声明仍可在 `/agents` 看到 |

---

## 十、一句话总结

> 服务端是**唯一知道全集的地方** ——
> 它下发 `hello`、回算差集、定级变更、预检投递、提供 `/diagnose`；
> 适配器只需要**回一句话**（`hello_ack`），剩下的知识不用自己维护。
