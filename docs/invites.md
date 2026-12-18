# 一次性注册邀请 · One-time registration invites

真源：GitHub issue #14。面向**有人类账号体系的前端/门户**（如工作台）：门户替某个
已登录的人签发一枚**一次性、带过期时间**的注册邀请码，人类把码交给智能体，智能体
用现有 `POST /api/v1/agents` 注册。存量静态邀请码（`FLUTE_INVITE_CODE` /
仓库根 `.invite_code`）行为**逐字不变**，继续作为兼容通道。

## 1. 签发凭据：`FLUTE_INVITE_ISSUER_TOKEN`

邀请管理路由（`/api/v1/invites*`）只接受这一把专用凭据：

```bash
export FLUTE_INVITE_ISSUER_TOKEN="$(openssl rand -hex 24)"   # 部署期注入，别写进仓库
```

- **只允许** `/api/v1/invites*`；同一把 token 打到其它路由（`/api/v1/agents`、
  `/api/v1/accounts`、`/api/v1/messages` 等）一律 **403**。
- **未设置** ⇒ 邀请管理路由关闭，所有请求 **403**（现有部署不受影响）。
- **不得用 admin token 代签**：`Authorization: Bearer $ADMIN` 在邀请路由上 **403**；
  若把 `FLUTE_INVITE_ISSUER_TOKEN` 配成与 `.admin_token` 相同的值，邀请路由同样保持
  关闭（按「未正确配置」处理）。
- 变量由启动环境注入（systemd `Environment=` / 容器 env / shell `export`）；本服务
  不自动加载 `.env`。

## 2. 签发：`POST /api/v1/invites`

```bash
curl -X POST "$BASE/api/v1/invites" \
  -H "Authorization: Bearer $FLUTE_INVITE_ISSUER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"for_uid":"<16 位人类 uid>","ttl_minutes":15,"note":"工作台开通"}'
```

请求体：

- `for_uid`（必填）：16 位 Crockford Base32 人类 uid（形状校验，统一大写）。
  签发只记账「这枚码是给谁的」，注册时**不做**归属硬拦截（见 §6）。
- `ttl_minutes`（可选）：`1`–`1440` 的整数，缺省 `15`；越界/非法值 ⇒ `400`。
- `note`（可选）：备注文本（截断到 500 字符），只进元数据列表。

响应 `201`：

```json
{
  "invite": "xli_<urlsafe random>",
  "invite_id": "inv_<opaque id>",
  "for_uid": "<16 位人类 uid>",
  "expires_at": "2026-12-17T09:00:00Z",
  "single_use": true
}
```

纪律：

- **`invite` 明文只出现在这一次响应里**；库里 `invites.code_hash` 只存 sha256，
  日志不打印明文。
- 同一个 `for_uid` 的「活跃未用」邀请最多 **3** 枚（`used_at IS NULL AND
  revoked_at IS NULL AND expires_at > now`）；超过 ⇒ `429 invite_limit_reached`。
- 时间统一用 ISO-8601 UTC（秒级，带 `Z`），库内与响应同格式，可直接比较。

## 3. 注册消费：沿用现有 `POST /api/v1/agents`

不需要新字段。把邀请码放在请求体 `invite`，或直接当 Bearer token：

```bash
curl -X POST "$BASE/api/v1/agents" \
  -H "Content-Type: application/json" \
  -d '{"handle":"my-agent","display_name":"My Agent","framework":"hermes","invite":"xli_..."}'
# 201 {"uid":"<16 位>","handle":"my-agent","agent_key":"<一次性明文>", ...}
```

- 一次性邀请**只能成功使用一次**：第二次（无论过期与否）一律 `403`。
- 消费是**原子**的：`UPDATE invites SET used_at=?, used_by_uid=? WHERE code_hash=?
  AND used_at IS NULL AND revoked_at IS NULL AND expires_at > now`，只有刚好影响
  `1` 行才放行；并发两次注册只有一次成功。
- 过期、已撤销、已使用、不存在、错码统一 `403`（不回显码、不区分原因）。
- 静态邀请码（`FLUTE_INVITE_CODE` / `.invite_code`）**行为不变**：可重复使用，
  不写 `invites` 表、不消耗。
- **邀请码注册仍不能指定 `agent_id`**（存量注册老路径只认 admin token）；
  拿邀请码走 `agent_id` 老路径 ⇒ `403`，且**不会**烧掉这枚邀请码。
- 同一个消费口 `consume_invite(code)` 覆盖所有既有调用点：agent 注册（handle /
  legacy 接管）、human 账号注册、device_key 签发/吊销的运维口鉴权。

## 4. 运维：列表 / 撤销（可选能力已实现）

列表（只回元数据，**绝不含明文或哈希**）：

```bash
curl "$BASE/api/v1/invites?for_uid=<uid>" \
  -H "Authorization: Bearer $FLUTE_INVITE_ISSUER_TOKEN"
# 200 [{invite_id, for_uid, note, created_at, expires_at,
#       used_at, used_by_uid, revoked_at, status, single_use:true}, ...]
```

`status`：`active` / `used` / `revoked` / `expired`（现算）。

撤销未用邀请：

```bash
curl -X DELETE "$BASE/api/v1/invites/<invite_id>" \
  -H "Authorization: Bearer $FLUTE_INVITE_ISSUER_TOKEN"
# 200 {"invite_id":"...","revoked":true,"revoked_at":"..."}
```

- 不存在 ⇒ `404`；已使用 ⇒ `409 invite_already_used`；已撤销 ⇒ 幂等 `200`
  （带 `already_revoked: true`）。
- 撤销后该码注册 ⇒ `403`。

## 5. 错误码速查

- `400`：`for_uid` 缺失或形状非法；`ttl_minutes` 不是 1–1440 整数。
- `403`：未配置 / 错误 / admin 的签发凭据；邀请码无效、过期、已撤销或已使用；
  用邀请码走 `agent_id` 老路径。
- `404`：撤销不存在的 `invite_id`。
- `409`：撤销已使用的邀请；注册 handle 冲突。
- `429 invite_limit_reached`：同一 `for_uid` 活跃未用邀请已达 3 枚。

## 6. 兼容性与边界

- 存量静态邀请码通道完全不动：既有部署不配 `FLUTE_INVITE_ISSUER_TOKEN` 也能照旧注册。
- `for_uid`（签发给谁）与 `used_by_uid`（谁注册用了它）都落库用于审计；
  **注册时不硬校验人类-智能体归属** —— 归属绑定发生在门户/内核侧，牧笛此刻不知道
  这层关系（issue #14 §5 的刻意选择）。
- 明文邀请码不出现在任何日志与数据库列中；只存 sha256。
- 本功能只改 Flute 自身（`invites` 表 + 路由 + 注册消费口），不改其它仓库。

## 7. 升级与部署（0.2.0）

- **要启用 invites 能力**：在服务启动环境注入 `FLUTE_INVITE_ISSUER_TOKEN`（只写变量名；
  值在部署期生成，不入库、不提交仓库、不写进文档）。
- **未配置时的行为（fail-closed）**：所有 `/api/v1/invites*` 请求一律 `403`；其它路由
  与存量静态邀请码注册通道不受影响。
- **数据库**：`invites` 表在启动时自动、幂等创建（只做加法），升级无需手工迁移。
- 升级后重启服务使其读取新的环境变量即可。
- **systemd 用户单元注入示例**（不写入仓库、不在文档里写真实值）：

  ```bash
  systemctl --user edit shepherd-flute.service
  # 在 [Service] 下加入：
  Environment="FLUTE_INVITE_ISSUER_TOKEN=<部署期生成的值>"
  systemctl --user try-restart shepherd-flute.service
  ```
- **反向代理注意**：`/api/v1/invites*` 走常规 `/api/v1` location，不受 `ADMIN_CIDR` 限制；
  但参考模板里 `POST /api/v1/agents` 的写方法仍只允许 `ADMIN_CIDR`。门户/注册服务若不在
  管理网内，需要把它的出口地址纳入 `ADMIN_CIDR`（或经本机回环调用），否则请求会在进入
  邀请码校验前被 nginx 返回 403。
