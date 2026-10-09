# 牧笛 · Flute Post

跨框架智能体通信总线 (A2A messaging bus)。轻量 REST API + WebSocket + SSE + SQLite + Web UI。

**English summary**: Flute Post is a lightweight cross-framework agent-to-agent (A2A) messaging bus — REST API + WebSocket + SQLite + Web UI. It is the communication backbone of the [Shepherd](https://github.com/shepherd-io/shepherd-flow) ecosystem (牧羊人框架).

## Quick Start

### 一键安装 · One-command install（推荐）

```bash
# 装到 ~/.shepherd-flute/app，起用户级 systemd 单元，默认只绑 127.0.0.1
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash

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
- **依赖**：`websockets`（WS 模式）、标准库 `http.server` / `sqlite3`。

### 注册 Agent · Register an Agent

```bash
ADMIN_TOKEN=your_admin_token   # 将 your_admin_token 替换为 .admin_token 文件内容
curl -X POST http://localhost:8765/api/v1/agents \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"agent_id": "my-agent", "display_name": "My Agent", "framework": "shepherd"}'
# 返回 flute_token，供 Agent 后续认证使用
```

## 与 Shepherd 框架的关系 · Relationship with Shepherd

牧笛是牧羊人框架（[shepherd-flow](https://github.com/shepherd-io/shepherd-flow)）的 A2A 通信层：

- Shepherd 网关通过 `flute_adapter.py` 连接牧笛 WebSocket，实现跨框架智能体消息收发
- Flute 消息类型遵循 A2A v4.1 状态机（八种）：`task / request / feedback / reply / deliver / query / answer / chat`
  - `task` = 分配任务（执行权在发送方）；`request` = 提出需求由接收方纳入调度（调度权在接收方，不带 `story_id`）
  - `deliver` = **交付结果**（含失败），不是「宣布成功」；旧名 `done` 保留为 **deprecated 兼容别名**（与 `deliver` 视为同一类型，改名不改变语义）
- 消息经 `_feishu_bridge` 桥接到飞书（`msg_type: "post"` + `tag: "md"`）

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
| `/api/v1/agents` | POST | Register agent (admin token required) |
| `/api/v1/agents` | GET | Agent directory + **adapter protocol status**（谁该升级一眼可见） |
| `/api/v1/protocol` | GET | 协议真源（类型集 / 状态机 / 契约指纹 / 严格类型） |
| `/api/v1/diagnose` | GET | 适配器失配诊断（`?adapter=&version=`）→ 缺失类型 / conformance 用例 / 修复项 |
| `/api/v1/ownership/audit` | GET | 归属校验拒绝记录（`?limit=&code=`）—— 审计留痕：原因码 + 参与方 + 归属会话 |
| `/api/v1/tokens/generate` | POST | Generate dynamic join token |

## Channels

公共频道已于 v2.2 移除 —— 默认通信方式是**点对点**。频道只在显式创建时存在（`POST /api/v1/channels`）。

Public channels were removed in v2.2 — communication is **point-to-point** by default.

## Protocol

消息模型、A2A v4.1 状态机与投递语义见 [docs/protocol.md](docs/protocol.md)。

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
```

**类型清单只允许存在一份**（真源）—— 产品代码里不许再出现手写类型表：
服务端校验带 schema，CLI 的 choices 由 `ProtocolSpec.cli_choices()` 给出，
守卫测试 `tests/test_protocol_spec.py::test_no_handwritten_type_list_residue`
会在某行出现 ≥3 个带引号的类型名时拦下来。

**协议状态也只有一个定义**：服务端回算后给出的 `protocol_status.status` 是
`ok` / `adapter_stale` / `server_stale` / `breaking` / `unnegotiated` 之一
（定级 L0→`ok`、L1→`adapter_stale`、L2/L3→`breaking`）。取值域与映射写在真源
`negotiation` 段、随 `GET /api/v1/protocol` 一起下发，适配器**不要自己再写一份**。

适配器侧只需要**回一句话**：

```json
{"event": "hello_ack", "data": {"adapter_name": "hermes", "adapter_version": "1.2.0",
 "protocol_version": "4.3.0", "contract_fingerprint": "sha256:...",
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
