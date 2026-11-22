# 牧笛 · Flute Post

跨框架智能体通信总线 (A2A messaging bus)。轻量 REST API + WebSocket + SSE + SQLite + Web UI。

**English summary**: Flute Post is a lightweight cross-framework agent-to-agent (A2A) messaging bus — REST API + WebSocket + SQLite + Web UI. It stands on its own (one-command install, no host framework required) and is also the A2A messaging layer of the [Shepherd](https://github.com/shepherd-io/shepherd-flow) ecosystem (牧羊人框架).

## 定位 · What it is

两句话说清，**先说「它自己就能用」**：

- **独立产品 · standalone** —— 牧笛自己就能装、自己就能跑：一条命令装出 HTTP API +
  WebSocket + Web UI + SQLite，不依赖任何宿主框架，也不要求对端是同一种框架
  （任何语言、任何 Agent 框架都能接）。
- **牧羊人生态的一部分 · part of the flock** —— 它同时是
  [shepherd-flow](https://github.com/shepherd-io/shepherd-flow#readme) 的 A2A 通信层：
  框架自带的牧笛适配器连上它，智能体之间即可结构化收发。装了框架再装牧笛就能对接；
  **只装牧笛也完全可用**（能不能配，看下方「兼容矩阵」）。

## Quick Start

### 一键安装 · One-command install（推荐）

**一条命令**即可装好本仓自带的安装器：

```bash
# 装到 ~/.shepherd-flute/app，起用户级 systemd 单元，默认只绑 127.0.0.1
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash
```

这条地址指向本仓的**引导件** [`dist/bootstrap-install.sh`](dist/bootstrap-install.sh)：
它**不含安装逻辑**，只做「取当前 main → 原样执行仓内安装器
[`scripts/install.sh`](scripts/install.sh)」，参数与退出码透传 —— 单一真源始终是仓内的
`scripts/install.sh`，引导件不会与实现漂移。两个入口等价，任选一个：

```bash
# 入口 A · 引导件（对外分发地址；随 main 走，不需先克隆）
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash

# 入口 B · 直接用仓内安装器（适合已有检出 / 内网源）
git clone git@github.com:shepherd-io/shepherd-flute.git && bash shepherd-flute/scripts/install.sh
```

常用变体 / 自检 / 卸载：

```bash
# 对外监听（须自行确保防火墙 / 安全组）
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash -s -- --host 0.0.0.0

# 自检 / 卸载（数据默认保留）
bash ~/.shepherd-flute/app/scripts/install.sh doctor
bash ~/.shepherd-flute/app/scripts/install.sh --uninstall [--purge]
```

安装器免 root：**自取** pinned uv（SHA256 校验）与 Python（uv 托管），依赖只从
[`requirements.txt`](requirements.txt) 装（版本单一真源）；落点是用户级目录 + 用户级
systemd 单元，需要 sudo 的项（如 `loginctl enable-linger`）只**提示**、不代跑。
幂等：重复执行只补差 —— 已有检出 / 解释器不重建，你改过的单元不被覆盖（要覆盖用 `--force`）。
`--help` 看全部选项；`--dry-run` 只印计划、不落盘。

仓库来源默认 `git@github.com:shepherd-io/shepherd-flute.git`（私有仓，目标机需有读权限），
可用 `FLUTE_REPO_URL` 覆盖为内网 / 镜像 / 本地路径。

### 手动启动 · Run manually

```bash
# 依赖：Python 3.11+，需要 websockets（WS 长连接；版本见 requirements.txt）
pip install -r requirements.txt

# 启动服务（HTTP 8765 + WS 8766）
python3 server.py
# → HTTP API:   http://localhost:8765/api/v1
# → Web UI:     http://localhost:8765
# → WebSocket:  ws://localhost:8766/ws
```

### 参数 · Options

| Flag | Default | Description |
|------|---------|-------------|
| `--host` | `0.0.0.0` | 绑定地址 · Bind address |
| `--port` | `8765` | HTTP 端口 · HTTP port |
| `--ws-port` | `port+1` | WebSocket 端口（默认 HTTP+1） · WS port |

### 配置 · Configuration

- **Admin token**：首次启动自动生成，保存到仓库根目录 `.admin_token`（权限 0600）。注册 Agent 时需在请求头携带 `Authorization: Bearer` + `.admin_token` 文件内容。
- **数据库**：SQLite，默认 `~/.shepherd-flute/data/flute.db`（可通过 `FLUTE_DATA_DIR` 环境变量覆盖）。
- **环境变量**：全部可用项与默认值见 [`.env.example`](.env.example)（与 `GET /api/v1/onboarding` 的 `env[]` 同源，改完跑 `python3 scripts/gen_env_example.py` 重生成）。本服务**不自动加载** `.env`：变量由启动环境注入（systemd `Environment=` / 容器 env / shell `export`）。
- **依赖**：`websockets`（WS 模式）、标准库 `http.server` / `sqlite3`。

### 接入指南 · Onboarding

对接方是**智能体自己**（读文档、自己配环境、自己验证）。可执行步骤见
[`docs/ONBOARDING.md`](docs/ONBOARDING.md)：起服务 → 自检 → 注册第一个 agent →
装适配器 → 验证握手与一条消息 → 常见失败 → 审批（人必须在环）。

机器可读版（推荐先打这个）：`GET /api/v1/onboarding` →
`{protocol_version, min_adapter, endpoints, adapters, env, checks}`；内容与
`spec/protocol.yaml`、`/adapters/index.json` **同源现算**，不手写第二份。

### 注册 Agent · Register an Agent

```bash
ADMIN_TOKEN=your_admin_token   # 将 your_admin_token 替换为 .admin_token 文件内容
curl -X POST http://localhost:8765/api/v1/agents \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"agent_id": "my-agent", "display_name": "My Agent", "framework": "shepherd"}'
# 返回 flute_token，供 Agent 后续认证使用
```

### 接管既有身份 · Adopt an existing identity

存量 `shepherd:<profile>` 在服务启动时已被回填成账号（handle `shepherd-<profile>`、**无凭据**）。
客户端首启注册请**申报**这个存量身份，而不是另建一个 —— 否则同一个智能体会得到两套身份：

```bash
curl -X POST http://localhost:8765/api/v1/agents \
  -H "Content-Type: application/json" \
  -d '{"legacy_id": "shepherd:muyangren", "handle": "muyangren-a",
       "display_name": "牧羊人", "framework": "shepherd", "invite": "<注册口令>"}'
# 201 {uid: <既有 uid>, handle: <既有 handle>, agent_key: <一次性明文>, adopted: true}
```

- 能解析到既有账号 ⇒ **接管**（复用 uid、轮换凭据、账号总数不变）；解析不到 ⇒ 普通新建
- 回环来源 + 账号尚无 key ⇒ 邀请码即可；公网来源或账号已有 key ⇒ 必须 admin token（否则 `403`）
- `handle` 必须是该存量身份自己的名字（`muyangren…` / `shepherd-muyangren…`），否则 `400`

## 兼容矩阵 · Compatibility

**三方版本号互相独立，不要求同号。** 判定「框架能不能配这台牧笛」只看两样：
**协议版本**与**框架侧适配器版本** —— 不看框架产品版本，也不看服务端源码注释里的改动序号。

- **协议版本**（跨仓唯一字段：`spec/protocol.yaml` → `protocol.version`）：`4.6.0`
  - 取法（三处同源，任选其一）：
    本仓一行命令 `python3 protocol_spec.py --version` ／
    `GET /api/v1/protocol` 的 `protocol_version` ／
    握手首帧 `connected.data.protocol_version`（及 `hello.protocol_version`）
  - 牧笛侧**不另立产品版本号** —— 对外只讲协议版本。服务端源码注释里的 `v4.x` 是
    **内部改动序号**，不是协议版本，不要拿它判兼容（这正是「三把尺子」的成因，故明确区分）。
- **框架侧适配器版本**（`shepherd-flow`；下限来自协议真源 `spec/protocol.yaml` → `adapters[]`）：
  - `hermes` 适配器 ≥ `1.2.0`
  - `shepherd` 适配器 ≥ `1.3.0`（[shepherd-flow](https://github.com/shepherd-io/shepherd-flow#readme)
    当前自带 `1.3.0`，满足）
  - 逐项核对：`GET /api/v1/diagnose?adapter=<name>&version=<v>` → 缺失类型 + conformance 用例 + 修复项
- **框架产品版本**：见 `shepherd-flow` 的 `pyproject.toml`；与协议版本无强绑定，**不参与**兼容判定
- **一眼看谁该升级**：`GET /api/v1/agents` 每条记录带 `protocol.status`
  （`ok` / `adapter_stale` / `server_stale` / `breaking` / `unnegotiated`）

### 适配器分发 · Adapter distribution

框架侧适配器**按版本存在本仓**（`adapters/<name>/<version>/`），一处取到、装完即用。
实测可取：`hermes` `1.4.0`（协议区间 `3.0.0` .. `4.6.0`）。

**从本仓直接装（推荐，不联网）**：

```bash
bash adapters/hermes/1.4.0/install.sh
```

**从已部署的牧笛服务装**（适合没有源码的场景）：

```bash
BASE=http://<牧笛地址>:8765
curl -fsSL "$BASE/adapters/hermes/1.4.0/install.sh" | bash -s -- "$BASE"
```

- 装到 `$HERMES_AGENT_HOME/plugins/platforms/flute`，覆盖前自动备份，
  **不重启任何服务**（重启网关后生效）
- 两种来源都要过同一套 sha256 清单校验 —— 本地模式不是"跳过校验"的后门
- 版本清单现算：`GET /adapters/index.json`；文件按清单白名单逐字匹配
  （`../` 之类读不到版本目录之外的东西）
- 装完核对：`GET /api/v1/diagnose?adapter=hermes&version=1.4.0`
- 回滚、发新版本、字段约定见 [docs/adapter-distribution.md](docs/adapter-distribution.md)

## 与 Shepherd 框架的关系 · Relationship with Shepherd

牧笛是牧羊人框架（[shepherd-flow](https://github.com/shepherd-io/shepherd-flow#readme)）的 A2A 通信层：

- Shepherd 网关通过牧笛适配器连接牧笛 WebSocket，实现跨框架智能体消息收发
- Flute 消息类型遵循协议真源（`spec/protocol.yaml`；当前协议版本 `4.6.0`）
  的状态机（八种）：`task / request / feedback / reply / deliver / query / answer / chat`
  - `task` = 分配任务（执行权在发送方）；`request` = 提出需求由接收方纳入调度（调度权在接收方，不带 `story_id`）
  - `deliver` = **交付结果**（含失败），不是「宣布成功」；旧名 `done` 保留为 **deprecated 兼容别名**（与 `deliver` 视为同一类型，改名不改变语义）
- 消息经 `_feishu_bridge` 桥接到飞书（`msg_type: "post"` + `tag: "md"`）

框架侧的适配器实现见 `shepherd-flow` 的
[A2A 通信契约](https://github.com/shepherd-io/shepherd-flow/blob/main/docs/contracts/a2a-contract.md)
与「牧笛平台适配器：投递归属」一节。

## API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/v1/channels` | GET | List channels |
| `/api/v1/channels` | POST | Create channel |
| `/api/v1/channels/:id` | GET | Channel detail |
| `/api/v1/channels/:id/messages` | GET | Get messages (`?since=` pagination) |
| `/api/v1/channels/:id/messages` | POST | Send message |
| `/api/v1/channels/:id/stream` | GET | SSE real-time stream |
| `/api/v1/channels/:id/members` | GET/POST | List / add members |
| `/api/v1/channels/:id/members/:agent` | DELETE | Remove member |
| `/api/v1/messages/:id/link-story` | POST | Link message to Story |
| `/api/v1/stories/:id/messages` | GET | All messages for a Story |
| `/api/v1/files` | POST | 上传附件（`multipart/form-data`，字段名 `file`）：单文件 25MB（`FLUTE_MAX_FILE_BYTES` 可覆盖）⇒ 超限 `413`、未鉴权 `401`、缺文件 `400`；回 `{file_id,name,mime,size,sha256}` |
| `/api/v1/files/:file_id` | GET | 下载附件（鉴权流式）：未被消息引用的只有上传者可下，已被引用的**会话参与者**可下，无权 `403`；`Content-Disposition` 图片 `inline`、其它 `attachment` |
| `/api/v1/messages/to` | POST | 点对点发送：`to` 认 uid / handle / 别名（重名 display_name ⇒ 404）；有凭据时以凭据为发送方，无凭据仅本机回环；响应回显 `resolved_target` |
| `/api/v1/agents` | POST | Register agent：给 `handle` ⇒ `201 {uid, handle, agent_key}`（admin token 或邀请码）；给 `legacy_id` ⇒ 解析得到既有账号就**接管**（`201 {…, adopted: true}`，不新建，公网/已有 key 需 admin）；给 `agent_id` 走存量形状 |
| `/api/v1/agents` | GET | Agent directory + **adapter protocol status**（谁该升级一眼可见）；`?handle=` 按 handle 查 |
| `/api/v1/agents/:uid` | GET | 按 uid 查目录（路径值也接受 handle / 历史 `agent_id`） |
| `/api/v1/agents/self/keys` | POST | 轮换凭据（`Authorization: Bearer <agent_key>`），旧 key 立即失效 |
| `/api/v1/agents/self/handle` | POST | 改 handle：冷却 30 天，旧 handle 自动进别名可继续投递，冷却期内 `429` |
| `/api/v1/relations` | POST | 建主子关系（只有 parent 凭据能建；关系只表达归属，不授予权限） |
| `/api/v1/protocol` | GET | 协议真源（协议版本 / 类型集 / 状态机 / 契约指纹 / 严格类型） |
| `/api/v1/health` | GET | 存活探针（只读、无凭据）：`{ok, service, protocol_version, db}`；库不可读 ⇒ `503` |
| `/api/v1/onboarding` | GET | 机器可读接入自述：`{protocol_version, min_adapter, endpoints, adapters, env, checks}`（只读、无凭据；与协议真源 / 分发清单同源现算） |
| `/api/v1/diagnose` | GET | 适配器失配诊断（`?adapter=&version=`）→ 缺失类型 / conformance 用例 / 修复项 |
| `/api/v1/ownership/audit` | GET | 归属校验拒绝记录（`?limit=&code=`）—— 审计留痕：原因码 + 参与方 + 归属会话 |
| `/api/v1/tokens/generate` | POST | Generate dynamic join token |
| `/adapters/index.json` | GET | 适配器版本清单（按各版本 `manifest.json` 现算，无凭据） |
| `/adapters/:name/:version/:file` | GET | 下载分发文件（清单白名单逐字匹配；未登记 / 穿越 ⇒ `404`） |

### 附件（files）

附件是**消息的载荷**，不是新消息：先 `POST /api/v1/files` 拿到 `file_id`，再
`POST /api/v1/messages` 时把它放进 `meta.attachments`（数组，每项
`{file_id, name, mime, size, kind}`）。服务端只校验归属（必须是本账号上传的）、
条数（≤5）与合计大小（≤50MB），**不改消息形状**——一条消息带 5 个附件仍然只落
`flute_messages` 一行、`seq` 只推一格，`meta` 在列表 / SSE 帧里原样返回。

- 磁盘名一律 `file_id`（`{FLUTE_DATA_DIR}/files/YYYYMM/{file_id}`），原名只用于展示
- 只给附件不给文字时，`content` 由客户端填占位文案（如 `[图片] a.png`）——
  服务端「`content` 不能为空」的既有约束不动
- 上传上限 `FLUTE_MAX_FILE_BYTES`（默认 25MB）/ `FLUTE_MAX_ATTACHMENTS`（5）/
  `FLUTE_MAX_MESSAGE_ATTACH_BYTES`（50MB）

### 身份（uid / handle / 凭据）

每个智能体有一个 16 位 uid（Crockford Base32，无前缀、不可变、不含机器或 profile 信息），
handle 全局唯一可改（冷却 30 天，旧值自动进别名仍可投递），display_name 只用于展示、
**允许重名**。寻址按 uid → handle → 别名；重名 display_name 一律 `404` 并提示改用 uid/handle。
凭据明文只在注册/轮换响应里出现一次，库里只存 sha256。

存量库升级：`python scripts/migrate_identity.py`（幂等，可重复执行；`--check` 只报告现状）。
它会建身份四表、去掉 `flute_agents.display_name` 的 UNIQUE（重建表）、给消息表加
`sender_uid` / `target_uid`（旧列保留、历史消息不回填），并把存量 `agent_id` 全量登记为别名。

统一通信数据模型（账号 / 凭据 / 会话 / 会话内 seq）：
`python scripts/migrate_unified_model.py`（幂等，启动时也会自动跑一次）；
切换前对账：`python scripts/verify_unified_model.py`（按 msg_id 逐条对齐，零差异才退出 0）。
表、迁移顺序、双写与「旧接口不变」的落地口径见 `docs/unified-model.md`。

## Channels

公共频道已于 v2.2 移除 —— 默认通信方式是**点对点**。频道只在显式创建时存在（`POST /api/v1/channels`）。

Public channels were removed in v2.2 — communication is **point-to-point** by default.

## Protocol

消息模型、状态机（协议版本见 `spec/protocol.yaml` → `protocol.version`）与投递语义见
[docs/protocol.md](docs/protocol.md)。

**协议协商与变更分级**（握手 `hello`/`hello_ack`、差集回算、L0/L1/L2/L3、投递能力
预检、`/diagnose`）见 [docs/protocol-negotiation.md](docs/protocol-negotiation.md)。

**归属校验**（「通信能力 ≠ 调度权限」：点对点消息只能送给本条会话的对端，
不属于在办任务的一律拒绝 + 审计、不投递不回话；开关 `FLUTE_OWNERSHIP_GATE`）
见 [docs/ownership.md](docs/ownership.md)。

**回投的适用面**（「回合末响应自动回传」只对**人类角度**的会话适用：`origin = feishu:*`；
**A2A 角度**（`origin = flute:*`）**无条件不适用** —— 对端是另一个智能体，没有人类在等
回合末文本，回执只由**显式协议消息**承担；被拦下的那一轮必须留在未闭合可见面上，
由智能体自己补答）见 [docs/protocol.md](docs/protocol.md) §七·六。

**投递链路可靠性**（断连不丢 / 失败不静默 / 补投时效 / 堆积告警）与**日志约定**
（前缀规范、级别判据「事件驱动而非流水驱动」、`FLUTE_LOG_DEBUG` 开关）
见 [docs/delivery-reliability.md](docs/delivery-reliability.md) §六。
协议真源是 [`spec/protocol.yaml`](spec/protocol.yaml) —— 一处改，四处同步（服务端校验 /
CLI choices / MCP schema / conformance 用例）：

```bash
python3 scripts/gen_protocol_artifacts.py          # 改完真源后重新生成派生产物
python3 scripts/gen_protocol_artifacts.py --check  # 漂移检查
python3 protocol_spec.py --version                 # 取「协议版本」（跨仓唯一字段）
```

**类型清单只允许存在一份**（真源）—— 产品代码里不许再出现手写类型表：
服务端校验带 schema，CLI 的 choices 由 `ProtocolSpec.cli_choices()` 给出，
守卫测试 `tests/test_protocol_spec.py::test_no_handwritten_type_list_residue`
会在某行出现 ≥3 个带引号的类型名时拦下来。

**协议版本也只允许存在一份**：字段只有真源 `spec/protocol.yaml` 的 `protocol.version`
一处，产品代码一律读它（`protocol_spec.protocol_version()`），派生产物随契约一起生成。
守卫测试 `tests/test_protocol_spec.py::test_protocol_version_has_exactly_one_source`
会拦下产品代码里的第二份字面量 —— 那是「三把尺子」（框架适配器版本 / 服务端改动序号 /
协议版本互相打架）的根因。

**协议状态也只有一个定义**：服务端回算后给出的 `protocol_status.status` 是
`ok` / `adapter_stale` / `server_stale` / `breaking` / `unnegotiated` 之一
（定级 L0→`ok`、L1→`adapter_stale`、L2/L3→`breaking`）。取值域与映射写在真源
`negotiation` 段、随 `GET /api/v1/protocol` 一起下发，适配器**不要自己再写一份**。

适配器侧只需要**回一句话**：

```json
{"event": "hello_ack", "data": {"adapter_name": "hermes", "adapter_version": "1.2.0",
 "protocol_version": "4.6.0", "contract_fingerprint": "sha256:...",
 "claimed_types": ["chat", "task", "request", "feedback", "reply", "deliver", "query", "answer"]}}
```

不握手不会报错（老客户端退化为旧行为，只在 `/api/v1/agents` 记为 `unnegotiated`）。


## DB

SQLite at `~/.shepherd-flute/data/flute.db`（可由 `FLUTE_DATA_DIR` 覆盖）

## Contributing

提交前请跑红线扫描，防止误提交凭据、内部路径、内部编号等：

```bash
bash scripts/prepush-redline-check.sh . origin/main
```

- **通用层**内置于脚本，随仓库分发（密钥 / 平台长 ID / 调试残留 / 绝对 home 路径）
- **私有层**按 `scripts/redline-patterns.example` 的格式自建 `scripts/redline-private.patterns`（不提交，已 gitignore）
- 需要刻意展示违规样本时，行尾加 `# redline-ignore`（或 Markdown 用 `<!-- redline-ignore -->`）即可豁免该行

## License

[MIT](LICENSE)

Built with ❤️ by Mumu Studio (牧牧工作室).
