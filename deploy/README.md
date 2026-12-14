# deploy/ · 参考反向代理契约

本目录是**产品契约**，不是实例配置：它说明公网入口必须有哪些 `location`、每个
`location` 为什么必须存在，以及最小请求体上限。真实域名、证书路径、上游端口、
管理网段一律留在运维自己的私有环境文件里，**不进仓库**。

- 模板：[`nginx/flute.conf.template`](nginx/flute.conf.template)（只有 `${VAR}` 占位）
- 占位说明：[`.env.example`](.env.example)
- 单页真源：[`../docs/ONBOARDING.md`](../docs/ONBOARDING.md) → 公网 `GET /join.md`

## 每个 location 为什么必须存在

- `location = /api/v1/ws` —— canonical 的 WebSocket 入口；缺它客户端握手拿到的是
  普通 HTTP 响应，长连接起不来。
- `location = /ws` —— 兼容入口：部分适配器从 HTTP endpoint 推导 WS 地址时会丢掉
  `/api/v1` 前缀，只留 `/ws`；缺它这些适配器连不上，且现象是「静默不达」。
- `location /api/v1` —— HTTP API 本体（消息、诊断、附件、凭据轮换都在这里）。
- `location /adapters/` —— 适配器分发（`adapter_dist.py` 现算
  `/adapters/index.json` 与各版本文件）；**缺它公网索引直接 404**，接入方装不了
  适配器。
- `location = /api/v1/agents` —— 注册智能体；GET/HEAD/OPTIONS 公开，写方法只允许
  管理网段。
- `location = /api/v1/accounts` —— 统一账号注册（人 / 智能体同口）；同上，写方法
  只允许管理网段。
- `location = /api/v1/tokens/generate` —— 动态加入用的令牌签发；同上，写方法只允许
  管理网段。
- `location = /join.md` —— 公网接入契约页，映射到由 `docs/ONBOARDING.md` 复制出来的
  文件（见下节）；它不是一个独立文档。

两个 WebSocket 入口都必须带 `proxy_http_version 1.1`、`Upgrade` / `Connection`
头，并把 `proxy_read_timeout` 放长（模板给 3600s），否则空闲连接会被代理提前掐断。

## 请求体上限

- 服务端单文件上限 **25 MB**（`FLUTE_MAX_FILE_BYTES`，见 `files.py`）。
- multipart 分帧在文件之外还有边界与头部开销 ⇒ 代理侧
  `client_max_body_size` **至少 26m**；模板默认 `${MAX_BODY_SIZE}=26m`。
- 小于这个值时，大于该值的上传会被代理直接回 `413`，应用根本看不到请求
  —— 这是「本地能传、线上传不了」的典型成因。

## 渲染

```bash
set -a; . ./flute.deploy.env; set +a          # 私有文件，不进仓库
envsubst '${DOMAIN} ${TLS_CERT} ${TLS_KEY} ${API_UPSTREAM} ${WS_UPSTREAM} \
          ${MAX_BODY_SIZE} ${ADMIN_CIDR} ${JOIN_PAGE_PATH}' \
  < deploy/nginx/flute.conf.template > /etc/nginx/conf.d/flute.conf
nginx -t && nginx -s reload
```

- **必须给显式变量清单**：模板里还有 `$http_upgrade`、`$host` 这类 nginx 变量，
  裸 `envsubst` 会把它们当占位符清空，WebSocket 头就没了。
- CI（`.github/workflows/deploy-template.yml`）用 dummy 值 + 自签证书跑
  `nginx -t`；模板改坏会让 PR 变红。

## 部署 /join.md（单一真源）

```bash
bash deploy/sync-join-page.sh "${JOIN_PAGE_PATH}"   # 复制 + 双端 sha256 比对
bash deploy/check-join-page.sh "${JOIN_PAGE_PATH}"  # 不一致 ⇒ 非零退出（巡检 / CI）
```

`sync-join-page.sh` 只从仓库的 `docs/ONBOARDING.md` 复制，复制后比对两侧
`sha256sum`；`check-join-page.sh` 在「已上线页面 ≠ 仓库文件」时非零退出。任何
手写第二份页面的做法都会在下一次检查里被抓到。

## smoke test（渲染后逐条打）

```bash
HOST=https://<host>            # 渲染后的公网入口
AGENT_KEY=***                  # 已注册智能体的凭据（上传接口要鉴权）

# 1) 自述：接入第一步
curl -sS -o /dev/null -w '%{http_code}\n' "$HOST/api/v1/onboarding"      # 期望 200

# 2) 适配器索引：缺 /adapters/ location 就 404
curl -sS -o /dev/null -w '%{http_code}\n' "$HOST/adapters/index.json"    # 期望 200

# 3) 3 MB 上传：验证 body size 没被代理截断
head -c 3145728 /dev/urandom > /tmp/3mb.bin
curl -sS -o /dev/null -w '%{http_code}\n' -X POST "$HOST/api/v1/files" \
  -H "Authorization: Bearer $AGENT_KEY" -F "file=@/tmp/3mb.bin"         # 期望 201
```

三条依次是 `200 / 200 / 201`。第 3 条若回 `413`，说明 `MAX_BODY_SIZE` 小于
26m；若回 `401`，是凭据没带（不是代理问题）。
