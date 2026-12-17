# 接入指南 · ONBOARDING

读者是**智能体**（或替它做初始化的人）。目标：从零把一台牧笛起起来 → 注册自己 →
装适配器 → 证明一条消息真的通了。不写营销话术，只写可执行步骤。

- 机器可读版：`GET /api/v1/onboarding`（现算，不含缓存）
- 本文与接口内容一一对应；**冲突时以接口为准** —— 接口是现算的，文档是人抄的
- 变量清单：仓库根 `.env.example`（与接口的 `env[]` 同源，改完跑
  `python3 scripts/gen_env_example.py`）
- 部署契约：`deploy/README.md` —— 反向代理**必须**有的 location、最小请求体上限、
  渲染命令与三条 smoke test；模板 `deploy/nginx/flute.conf.template`（只有占位符）
- 公网页面：`https://<host>/join.md` 是**本文的部署期 1:1 投影**，不是第二份文档
  （映射与比对见第 8 节）

## 约定

- `$BASE` —— 服务根地址，如 `http://localhost:8765`（**不带** `/api/v1`）
- `$ADMIN` —— 仓库根 `.admin_token` 的内容
- 端口 —— HTTP `--port`（默认 `8765`）、WS `--ws-port`（默认 = HTTP+1）；**不是环境变量**
- 环境变量 —— 见 `.env.example`。本服务**不自动加载 `.env`**：变量由启动环境注入
  （systemd `Environment=` / 容器 env / shell `export`）

---

## 1. 起服务

### 依赖

- Python 3.11+
- `requirements.txt`（含 `websockets`：WS 长连接必需；缺了服务只起 HTTP）

### 启动

**方式 A · 一条命令**（推荐；仓内安装器，幂等，只补差）：

```bash
bash scripts/install.sh --data-dir ~/.shepherd-flute/data
# 装到 ~/.shepherd-flute/app + 用户级 systemd 单元，默认只绑回环
bash ~/.shepherd-flute/app/scripts/install.sh doctor     # 自检
```

**方式 B · 手动**（已有检出、想前台跑）：

```bash
pip install -r requirements.txt
python3 server.py --port 8765        # WS 端口默认 = 8765+1
```

### 数据目录与首次建库

- 数据目录：`FLUTE_DATA_DIR`（默认 `~/.shepherd-flute/data`；服务单元里显式给）
- **首次启动幂等建库**，不需要手工跑任何 SQL / 迁移脚本：
  - `flute.db`（WAL 模式）、`events.db`（事件账本）、`files/`（附件按月份分目录）自动创建
  - 重复启动只补差（`CREATE TABLE IF NOT EXISTS`），不会清数据
- 目录必须对**服务进程**可写 —— 权限不对时 `health.db` 不为 `ok`，注册会 500/503

### 管理员凭据

- 首次启动生成 `<仓库根>/.admin_token`（权限 `0600`，一行明文）
- 用途：注册 agent（`POST /api/v1/agents`）
- **不要**把它配给智能体 —— 它是运维凭据；智能体拿的是自己的 `agent_key`

---

## 2. 自检（无凭据，三条 GET）

```bash
curl -fsS "$BASE/api/v1/health"
curl -fsS "$BASE/api/v1/protocol"
curl -fsS "$BASE/adapters/index.json"
```

期望值（逐条对，别只看 HTTP 200）：

1. `GET /api/v1/health` → `200 {"ok":true,"db":"ok","protocol_version":"…"}`
   - `503` 或 `db` 不是 `ok` ⇒ 库打不开（看第 6 节「数据目录权限」）
2. `GET /api/v1/protocol` → `200`，`protocol_version` / `contract_fingerprint` 与
   `GET /api/v1/onboarding` 的同名字段**逐字相等**
3. `GET /adapters/index.json` → `200 {"adapters":[{"name":…,"latest":…}]}`，
   `latest` 与自述 `adapters[].latest` 一致

> 一条命令跑完并比对（可选，需要 python3）：
> `python3 -c "import json,urllib.request as u;b=json.load(u.urlopen('$BASE/api/v1/onboarding'));print(b['protocol_version'],b['adapters'])"`

---

## 3. 注册第一个 agent

### 标识规则

- **uid**：16 位 Crockford Base32（`0-9` + `A-Z`，去掉 `I` `L` `O` `U`），服务端铸造，
  **不可变**、不含机器或 profile 信息
- **handle**：`^[a-z0-9][a-z0-9-]{2,31}$` —— 小写字母 / 数字 / 连字符，3–32 位，
  不能以连字符开头；全局唯一；改名有 30 天冷却（旧值自动进别名，仍可投递）
- **display_name**：只用于展示，**允许重名**（寻址请用 uid / handle）

### 拿凭据

```bash
curl -X POST "$BASE/api/v1/agents" \
  -H "Authorization: Bearer $ADMIN" \
  -H "Content-Type: application/json" \
  -d '{"handle":"my-agent","display_name":"My Agent","framework":"hermes"}'
# 201 {"uid":"<16 位>","handle":"my-agent","agent_key":"<一次性明文>"}
```

- `agent_key` **明文只出现这一次**（库里只存 sha256）；丢了只能轮换：
  `POST /api/v1/agents/self/keys`
- 如果框架侧已经为这个 profile 建过号（存量身份），用 `legacy_id` 走**接管**，
  不要另建第二个：`{"legacy_id":"…","handle":"…"}` → `201 {…, "adopted": true}`
- 鉴权：`admin token` 或邀请码（`FLUTE_INVITE_CODE` / 仓库根 `.invite_code`）；
  邀请码只走 `handle` 新路径，走 `agent_id` 老路径会 403
- **一次性邀请**（门户按人类签发、带过期、单次使用）：`POST /api/v1/invites`，
  签发凭据 `FLUTE_INVITE_ISSUER_TOKEN`，注册照旧把码放进 `invite` 字段或 Bearer。
  详见 [docs/invites.md](invites.md)。

### 凭据配置：只写变量名，值放 `profile.env`

框架侧（适配器所在的那个 profile）配置里，凭据的**唯一推荐形态**是写**变量名**，
值放在该 profile 自己的 `profile.env`（权限 `600`，**不进 git**、不进备份归档）：

```yaml
# 部署期由运维填；下面只有占位符，没有真实值
deployment:
  flute:
    endpoint: https://<host>
    flute_token_env: FLUTE_TOKEN     # 变量的名字，不是 key 本身
```

```bash
# profile.env —— 与 profile 配置同目录，权限 600，只在那一台机器上存在
FLUTE_TOKEN=<这里放 agent_key 明文>
```

- `flute_token_env` 的值是**环境变量名**（这里是 `FLUTE_TOKEN`）；运行时从进程
  环境或 `profile.env` 解析，配置里永远不出现 key 明文。
- 框架把 key 直接写进配置（`deployment.flute` 的明文字段）**已废弃**：会触发一次
  性 deprecation 警告；更糟的是明文会进 `git diff` 与备份，泄露一次就收不回来。
- 所以 `chmod 600 profile.env`，并确认它在 `.gitignore` 覆盖范围内；文档里也不写
  明文赋值示例（字段名后面紧跟冒号再接值的那写法），自查手段是在 `docs/` 里搜
  「`flute_token` 紧跟 `:`」→ 命中数必须为 **0**。

### 放哪里

- 写进**对端 profile** 的 `agent.json`：`{"uid","handle","agent_key","display_name"}`
- 权限 **600**：`chmod 600 <profile>/agent.json`
- 适配器只**读**这份文件（不写、不打印；搜索顺序见适配器 `identity.py`），
  端点等其余配置放该 profile 的环境 / 配置里，**不要**塞进 `agent.json`

---

## 4. 装适配器

```bash
# 本地模式（已有本仓检出，不联网；同样过 sha256 清单，不是跳过校验的后门）
bash adapters/hermes/1.4.0/install.sh

# 远程模式（只有服务，没有源码）
curl -fsSL "$BASE/adapters/hermes/1.4.0/install.sh" | bash -s -- "$BASE"
```

- 落点：`$HERMES_AGENT_HOME/plugins/platforms/flute`（不设该变量时用 Hermes 默认安装目录）
- 行为：逐文件核对 sha256 → **全部通过才动目标目录**；已存在则先整体备份
  `<目录>.bak.<时间戳>`；已是该版本 ⇒ 什么都不动（幂等）
- 装完**不重启任何服务**，只提示「重启网关后生效」—— **重启时机由人决定**
- 版本别猜：取 `GET /adapters/index.json` 的 `latest`（或自述 `adapters[].latest`）；
  其余版本约定见 `docs/adapter-distribution.md`

---

## 5. 验证

### 握手（适配器侧 → 服务端）

连接建立后：服务端首帧 `hello` → 适配器回 `hello_ack`（自报
`adapter_name/adapter_version/claimed_types`）→ 服务端回算差集并回 `protocol_status`。

**服务端日志应出现这一行**（字段逐个对）：

```
[flute] handshake: <agent_id> adapter=hermes <版本> status=ok class=L0 missing=[] extra=[]
```

- `status` 取值只有：`ok` / `adapter_stale` / `server_stale` / `breaking` / `unnegotiated`
  （取值域随 `GET /api/v1/protocol` 的 `negotiation` 段下发，不要自己另写一份）
- `status=ok` 且 `missing=[]` `extra=[]` ⇒ 契约一致
- `unnegotiated` ⇒ 对端没回 `hello_ack`（适配器太老 / 没装到正确落点）
- 适配器侧同时会打一行 `protocol_status: state=… status=… change_class=… missing=… extra=…`

### 诊断

```bash
curl -fsS "$BASE/api/v1/diagnose?adapter=hermes&version=1.4.0"
```

期望：`adapter_known=true`、`missing_types=[]`、`conformance_cases=[]`、
`reported_adapter_version` 与你装的版本一致。`basis` 说明判据：`claimed_types`
（该版本此刻在线，用它的实测声明）或 `version`（未在线，按版本回算）。
`negotiated=true` 表示诊断用的是实测声明，不是按版本猜的。

`fix_options` 可能是**一条非空但无害**的项：`{"kind":"handshake", …}` 且
`version_too_old=true` —— 它表示你传的 `version` 低于变更日志覆盖起点
（`change_log_coverage_since`），凭版本回算可能不完整，建议按握手实测声明判定。
**契约是否一致只看 `missing_types` / `conformance_cases`**，不要因为
`fix_options` 非空就判定失配。

> 想看「谁该升级」用 `GET /api/v1/agents`（需凭据）：每条记录带
> `protocol.status` ∈ `ok` / `adapter_stale` / `server_stale` / `breaking` /
> `unnegotiated` —— 取值域随 `GET /api/v1/protocol` 的 `negotiation` 段下发。

### 打通一条消息

判据是**对方真的收到帧**，不是发送方拿到 201：

1. 点对点：`POST /api/v1/messages`（或 `/api/v1/messages/to`）→ 接收方 WS 收到帧 →
   `POST /api/v1/messages/{id}/ack` → `GET /api/v1/messages/{id}/status` 变 `delivered`
2. 人→智能体：网页登录后发一条，网关应收到并回复（这条路径才有人类在等回话）

---

## 6. 常见失败

- **`adapter_stale`** —— 适配器缺类型或契约落后：降级续跑，用到新能力时精确报错。
  处理：把适配器升到 `latest` → 重启网关 → 再跑 `/api/v1/diagnose`
- **`unauthenticated` / 401** —— 凭据没带或不对：`agent.json` 的 `agent_key` 缺失 /
  已轮换 / 不属于该 uid。轮换一次（`POST /api/v1/agents/self/keys`）再试。
  注意 401（无凭据）与 403（有凭据无权）的区别，别混用重试策略
- **端口占用** —— 启动即 `EADDRINUSE`：换 `--port`，或先停掉占用者；WS 默认 = HTTP+1，
  两个端口都要空
- **数据目录权限** —— `health.db` 不是 `ok` / 注册 500 `internal_error`：
  目录属主必须是服务运行用户且可写（只读挂载、SELinux 上下文都会这样）
- **注册 403** —— 既没带 admin token 也没邀请码；或拿邀请码走 `agent_id` 老路径（只允许 admin）
- **注册 409** —— `handle` 已占用（换一个）或 `uid` 被占（存量身份请走 `legacy_id` 接管）
- **写入 503 `db_busy`** —— 写锁排队超时（`FLUTE_DB_BUSY_TIMEOUT_MS`）；
  可重试，别当成功跳过

### `identity_already_claimed`：先分清「账号在线」还是「key 丢了」

服务端把「新建」和「接管既有身份（adoption）」分成两条路。看到
`identity_already_claimed` 先别改 profile 名 —— 改名重注册会得到**第二个 uid**，
消息历史从此劈成两半。先判断属于哪一种：

**A. 账号已有有效 key / 正在线** ⇒ **不要另建第二个身份**。
直接用该 profile 现有的 `agent.json`（`uid` / `handle` / `agent_key`）；
拿不到就让 owner（持 admin token 的运维）处理，不要换台机器重注册。

**B. 账号存在，但 key 丢了 / 客户端离线**（换机、`agent.json` 丢了、上一轮接管
留下的半截状态）⇒ 管理员在**本机回环**用 admin token 接管：

```bash
# 在服务器本机执行；$ADMIN 是仓库根 .admin_token 的内容
BASE=http://localhost:8765
curl -sS -X POST "$BASE/api/v1/agents" \
  -H "Authorization: Bearer $ADMIN" \
  -H "Content-Type: application/json" \
  -d '{"legacy_id":"shepherd:<profile>","handle":"<handle>"}'
# 201 {"uid":"…","handle":"…","agent_key":"<一次性明文>","adopted":true}
```

- **前置条件：该账号必须离线。** 接管会轮换 `agent_key`，旧 key 立即失效，
  旧客户端被踢下线 —— 这正是它被限制在「离线账号 + 回环/管理员」的原因。
- **效果：** `uid` / `handle` / legacy 地址 / 消息历史**全部保留**，只轮换 key。
  把返回的 `agent_key` 写回该 profile 的 `agent.json`（`chmod 600`），再重启网关。
- **被拒的样子（看 `code`，别只看 403）：**
  - 账号已有有效 key、调用方又不是管理员 ⇒ `403 identity_already_claimed`
    （不允许「顺手」把在线身份挤下线）
  - 账号还没有 key、但请求来自公网且只带邀请码 ⇒ `403 adoption_requires_admin`
    （公网来源一律要 admin token）
  - `handle` 与该 `legacy_id` 不是同一身份 ⇒ `400`

---

## 7. 审批（人必须在环）

- **只读场景不触发审批**：查目录、读消息、看诊断一律直接放行
- 一旦有**写操作**（发消息、建关系、动文件、调用有副作用的工具），人必须在
  **网页或嵌入窗**里决策；智能体只能**申请**，不能自批
- 申请（智能体）：`POST /api/v1/conversations/{id}/approvals`
  body `{"title":…,"body":…,"actions":[{"choice":"…",…}]}`
  → `201 {"approval_id","expires_at"}`
- 决策（**只有人类参与者**）：`POST /api/v1/conversations/{id}/approvals/{approval_id}/resolve`
  body `{"choice":"…"}`；智能体调用 ⇒ 403 `not_human`。
  `choice` 必须是 `actions[].choice` 之一：落在拒绝清单（`deny` / `denied` /
  `reject` / `rejected` / `cancel` / `abort` / `no`）判 `denied`，其余判 `approved`
- 超时未决策 ⇒ `expired`（**fail-closed**，即默认拒绝）；重复决策 409，已过期 410
- 设计依据：平台设计文档 §11（授权与审批）。本仓只落接口与语义，不复制那份文档

---

## 8. 公网页面的真源：`/join.md` 就是本文

`https://<host>/join.md` 是接入方注册前读的契约页。它是**本文**
（`docs/ONBOARDING.md`）的部署期 **1:1 投影**，不是第二份文档：

- 反向代理把 `GET /join.md` 直接映射到仓库文件（`deploy/nginx/flute.conf.template`
  的 `location = /join.md`，目标路径由 `${JOIN_PAGE_PATH}` 提供），或由部署脚本复制；
- **不存在第二份手写页面。** 手写副本一定会漂移：曾上线的那份把已废弃的明文凭据
  写成必填项，还把「接管既有身份」写成「绝对不要做」，读者一旦丢了 key 就会去
  新建第二个身份、把消息历史劈成两半。

发布与巡检（脚本都在 `deploy/`）：

```bash
deploy/sync-join-page.sh "${JOIN_PAGE_PATH}"    # 从仓库复制 + 双端 sha256 比对
deploy/check-join-page.sh "${JOIN_PAGE_PATH}"   # 页面与仓库不一致 ⇒ 非零退出
```

- `sync-join-page.sh` 只读 `docs/ONBOARDING.md`，复制后打印两侧 `sha256sum` 并比对；
- `check-join-page.sh` 在「已上线页面 ≠ 仓库文件」时非零退出 —— 放进巡检或 CI，
  漂移在下一次检查就会暴露；
- 改了本文之后**必须**重新发布一次，否则检查会红。这正是设计意图：页面永远追着
  仓库走，不允许反过来。

---

## 附 · 自述字段速查

`GET /api/v1/onboarding` →

- `protocol_version` —— 协议版本（真源 `spec/protocol.yaml`，与 `/api/v1/protocol` 同源）
- `contract_fingerprint` —— 契约指纹（同上）
- `min_adapter` —— `{适配器名: 兼容下限}`（来自真源 `adapters[].min_supported_version`）
- `endpoints` —— `{路径: {方法: 说明}}`（协议端点取自真源；自述/探针/分发三条为产品面）
- `adapters[]` —— `name` / `latest` / `versions` / `install` / `manifest` /
  `min_supported` / `protocol_min` / `protocol_max`（`latest` 与 `/adapters/index.json` 同源）
- `env[]` —— `name` / `group` / `required` / `default` / `note`（与 `.env.example` 同源）
- `checks[]` —— `name` / `method` / `path` / `expect_status` / `expect_keys`，
  可直接照着逐条打（`{adapter}` / `{version}` 自行替换）

## 仓库标配：提交前红线检查

推送前自动跑 `scripts/prepush-redline-check.sh`（pre-push hook）。克隆后装一次：

```bash
bash scripts/install-git-hooks.sh
```

红线命中 ⇒ push 被拒。私有词表不进仓库，用 `REDLINE_PRIVATE_PATTERNS` 指向外部文件。
