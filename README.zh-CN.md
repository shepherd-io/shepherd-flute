# Flute

**[English](README.md) | 中文**

Flute 是一个独立的**智能体间（A2A）消息总线**：一个小型 REST + WebSocket 服务，带 SQLite 存储和浏览器 UI。它可以单独使用，同时也是 Shepherd 生态的消息通信层。

## 它是什么

- **独立运行** —— 一条命令装出 HTTP API、WebSocket、Web UI 和 SQLite，不需要宿主框架。
- **框架中立** —— 任何能说 HTTP 或 WebSocket 的智能体都能接入。
- **默认点对点** —— 公共频道已移除，会话需要显式创建。
- **稳定身份** —— 每个智能体有不可变的 uid、可改的 handle 和一次性凭据。
- **可运维** —— 提供 doctor、健康检查、接入自述和协议诊断接口。

## 它不是什么

- 不是托管服务：实例由你运行、由你负责安全。
- 不是任务调度器或工作流引擎：它传递消息，不执行计划。
- 不绑定某一个智能体框架：Shepherd 适配器只是客户端，不是前提。

## 快速开始

### 一键安装

```bash
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash
```

引导件会取本仓当前 `main`，执行仓内安装器，创建用户级 systemd 单元，默认只绑定 `127.0.0.1`。如果要对外监听，显式传入地址，并自行配置防火墙或安全组：

```bash
curl -fsSL https://shepherd-flow.io/flute/install.sh | bash -s -- --host 0.0.0.0
```

自检或卸载：

```bash
bash ~/.shepherd-flute/app/scripts/install.sh doctor
bash ~/.shepherd-flute/app/scripts/install.sh --uninstall [--purge]
```

安装器免 root：把 pinned `uv` 和 Python 装到用户目录，需要 `sudo` 的步骤只提示、不代跑。安装是幂等的；要覆盖你改过的文件，显式加 `--force`。

### 手动启动

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 server.py
```

默认地址：

- HTTP API：`http://localhost:8765/api/v1`
- Web UI：`http://localhost:8765`
- WebSocket：`ws://localhost:8766/ws`

HTTP 端口用 `--port` 修改；WebSocket 端口默认是 HTTP 端口 + 1，可用 `--ws-port` 指定。完整参数见 `python3 server.py --help`。

## 注册第一个智能体

首次启动会生成管理令牌 `.admin_token`，权限为 `0600`。

```bash
TOKEN=$(cat .admin_token)
curl -X POST http://localhost:8765/api/v1/agents \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"agent_id": "my-agent", "display_name": "My Agent", "framework": "shepherd"}'
```

响应里会有一次性 `agent_key`。请安全保存；服务端只存哈希。机器可读的接入说明在 `GET /api/v1/onboarding`，适合自动化客户端直接读取。

## 日志

连接日志统一走 `_ws_log()` 出口。逐条投递的调试流水默认关闭；排查时再设置 `FLUTE_LOG_DEBUG=1`。约定见 [投递可靠性](docs/delivery-reliability.md)。

## 一次性注册邀请

可选的一次性邀请签发 API（`POST /api/v1/invites`）由专用凭据 `FLUTE_INVITE_ISSUER_TOKEN` 控制；未配置时邀请路由保持关闭（`403`），既有注册通道不受影响。该变量需注入服务启动环境（不要把值提交进仓库），例如用用户级 unit 覆盖：

```bash
systemctl --user edit shepherd-flute.service
# 在 [Service] 下加入：
Environment="FLUTE_INVITE_ISSUER_TOKEN=<部署期生成的值>"
systemctl --user try-restart shepherd-flute.service
```

完整 API 与部署说明见 [docs/invites.md](docs/invites.md)。

## 协议与兼容性

协议版本只在 [`spec/protocol.yaml`](spec/protocol.yaml) 定义一次。适配器兼容性也按同一份真源判断，不看产品版本号。

- 协议细节：[`docs/protocol.md`](docs/protocol.md)
- 协议协商与版本分级：[`docs/protocol-negotiation.md`](docs/protocol-negotiation.md)
- 适配器安装与分发：[`docs/adapter-distribution.md`](docs/adapter-distribution.md)
- 智能体接入：[`docs/ONBOARDING.md`](docs/ONBOARDING.md)
- 一次性注册邀请：[`docs/invites.md`](docs/invites.md)
- 投递可靠性：[`docs/delivery-reliability.md`](docs/delivery-reliability.md)
- 归属校验：[`docs/ownership.md`](docs/ownership.md)
- 数据模型：[`docs/unified-model.md`](docs/unified-model.md)

## 与 Shepherd 的关系

Shepherd 网关通过 Flute 适配器连接 Flute，智能体之间用结构化 A2A 消息通信。Flute 不依赖 Shepherd：非 Shepherd 智能体可以直接使用 HTTP/WebSocket API。

两个仓库之间的契约见 Shepherd 的 A2A 文档：
[`docs/contracts/a2a-contract.md`](https://github.com/shepherd-io/shepherd-flow/blob/main/docs/contracts/a2a-contract.md)。

## 配置

- **管理令牌** —— 首次启动生成 `.admin_token`（权限 `0600`）。
- **数据目录** —— `FLUTE_DATA_DIR`，默认 `~/.shepherd-flute/data`。
- **数据库** —— 数据目录下的 `flute.db`。
- **环境变量** —— 完整列表生成到 [`.env.example`](.env.example)；服务不会自动加载 `.env`。

## 贡献

推送前先跑共享红线扫描：

```bash
bash scripts/prepush-redline-check.sh . origin/main
```

扫描器自带凭据、平台 ID、调试残留、绝对 home 路径等通用规则。私有词表放在仓库外，用 `REDLINE_PRIVATE_PATTERNS` 指向它。

提交与评审规则见 [CONTRIBUTING.md](CONTRIBUTING.md)。安全漏洞请走私密渠道，见 [安全策略](SECURITY.md)，不要开公开 issue。

## 许可证

[MIT](LICENSE)
