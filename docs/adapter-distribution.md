# 适配器分发 · Adapter distribution

牧笛仓库同时是**框架侧适配器**的分发源：别的实例一处取到、装完即用。
分发的对象是**适配器代码**（Hermes → 牧笛的 platform plugin），不是牧笛服务端本身。

- 为什么放这儿：上游（框架官方插件仓）暂时不收这个适配器，于是「谁的协议谁分发」——
  适配器和协议真源在同一个仓库、同一次发布，版本对不上是看得见的
- 为什么按版本冻结：适配器是**对端**运行的代码，协议一变就得让新老两端能在过渡期共存；
  一个版本一个目录、**不覆盖**，回滚就是「把上一个版本目录装回去」

## 目录长什么样

```
adapters/
  hermes/
    1.4.0/
      manifest.json          ← 该版本唯一清单（文件名 + sha256 + 协议区间）
      install.sh             ← 该版本的安装器（随清单一起发）
      plugin.yaml adapter.py __init__.py ask_gateway.py identity.py tools.py
      NOTES.md               ← 版本说明（人看；不在分发白名单里）
```

两条约定：

1. **一个版本一个目录，不覆盖。** 目录名就是适配器版本号（`ADAPTER_VERSION`）。
2. **仓库里没有静态 `index.json`。** 版本清单由服务端按各版本目录里的 `manifest.json`
   现算 —— 静态清单 + 磁盘目录是两份真源，必然有一处先腐坏（新增版本忘了改清单，
   或者清单写着已删的版本）。文件名单同理：**只认清单**，不认目录里恰好有什么。

## 清单字段（`manifest.json`）

- `name` —— 适配器名（`hermes`），必须与目录名一致
- `version` —— 适配器版本，必须与目录名、`adapter.py` 的 `ADAPTER_VERSION`、
  `plugin.yaml` 的 `version` **逐字相等**（构建脚本会拦，不一致直接失败）
- `protocol_min` / `protocol_max` —— 这一版适配器**能对接的协议版本区间**
  （不是适配器版本）。`protocol_min` 取 WS 传输面出现的协议版本（`3.0.0`），
  更老的协议走 SSE，本适配器只连 `/ws`；`protocol_max` 取打清单时的协议真源版本，
  即「这一版适配器是照着哪版协议发的」
- `files` —— `{文件名: sha256}`，只列真正该发出去的文件；`install.sh` 与
  `manifest.json` 自动可下载，不必登记
- `install_target` —— 落点（相对 `$HERMES_AGENT_HOME`）：`plugins/platforms/flute`
- `released_at` —— 发布日期
- `notes` —— 一句话摘要（正文在 `NOTES.md`，摘要从那里取，不另维护一份）

## 分发接口

```
GET /adapters/index.json
→ {"adapters":[{"name":"hermes","versions":["1.4.0"],"latest":"1.4.0"}]}

GET /adapters/hermes/<version>/<file>
→ 原始文件（源码/脚本按 text/plain，其余 application/octet-stream）
```

- **白名单匹配，不做路径拼接**：只允许 `manifest.json` 里登记过的文件名，外加
  `manifest.json` 与 `install.sh`。`../` 之类天生不在白名单里 ⇒ 版本目录之外的文件
  **结构上就读不到**（不是靠 `realpath` 前缀比对兜底）
- **只读、无凭据**：适配器是我们自己的代码，不含任何实例标识（endpoint / agent_id /
  token 全在**对端**的 profile 配置里）。因此这个接口不需要凭据，也不会因为匿名可读
  而泄露谁在用牧笛
- 状态码：`200` 正常；`404` 未发布的版本 / 未登记的文件名（含穿越尝试）；
  `500` 磁盘上的清单坏了（缺字段、哈希形状不对、清单自述与目录不一致）——
  坏了就报错，不发半份东西

## 安装（一条命令）

```bash
BASE=http://<牧笛地址>:8765
curl -fsSL "$BASE/adapters/hermes/1.4.0/install.sh" | bash -s -- "$BASE"
```

- 落点：`$HERMES_AGENT_HOME/plugins/platforms/flute`
  （`HERMES_AGENT_HOME` 默认 `$HOME/.hermes/hermes-agent`）
- 脚本里**没有默认端点**：地址必须由调用方给（`bash -s -- "$BASE"` 或 `FLUTE_BASE=$BASE`）
- 逐文件下载 → **先全部校验哈希，再动目标目录**：任一文件对不上就删掉刚下的全部临时文件、
  退出 1，目标目录一个字节都没变
- 目标目录已存在 ⇒ 整体备份成 `<目录>.bak.<时间戳>` 再覆盖
- 已是该版本 ⇒ 什么都不动（幂等）
- **不重启任何服务**：装完只打印「重启网关后生效」，重启时机由人决定

## 验证

1. 版本对不对：
   ```bash
   curl -s "$BASE/adapters/index.json"
   grep -m1 '^version:' "$HERMES_AGENT_HOME/plugins/platforms/flute/plugin.yaml"
   ```
2. 装上的文件和清单一致（安装器已经校验过一次；要复核就再比一次 sha256）：
   ```bash
   cd "$HERMES_AGENT_HOME/plugins/platforms/flute"
   sha256sum adapter.py tools.py
   curl -s "$BASE/adapters/hermes/1.4.0/manifest.json" | python3 -m json.tool
   ```
3. 服务端认不认这一版（缺哪些类型 / 要改什么，一条命令给全）：
   ```bash
   curl -s "$BASE/api/v1/diagnose?adapter=hermes&version=1.4.0"
   ```
4. 重启网关后看握手：连接建立时会走 `hello` → `hello_ack` → 服务端回算差集，
   日志里 `protocol_status` 为 `ok` 即契约一致；`adapter_stale` / `degraded` 表示
   该升级适配器（差异清单见上一条）。

## 回滚

**1.6.0 起**：安装器把备份落在**插件扫描树之外**，路径会打印出来
（`$HOME/.hermes/plugin-backups/flute/flute.<时间戳>`，可用 `FLUTE_BACKUP_ROOT` 覆盖）。
回滚 = 换回上一个版本目录：

```bash
TARGET="$HERMES_AGENT_HOME/plugins/platforms/flute"
BACKUP="$HOME/.hermes/plugin-backups/flute/flute.<时间戳>"
rm -rf "$TARGET"
cp -a "$BACKUP" "$TARGET"
```

**为什么换位置**：Hermes 按目录递归收 `plugin.yaml`，而 `PlatformRegistry.register` 是
last-writer-wins —— 备份若留在 `plugins/platforms/flute.bak.<ts>`，它会作为第二个 `flute`
平台在正式目录**之后**注册，于是**实际加载的是备份里的旧代码**（「改了正式目录不生效」
的成因）。所以 1.6.0 的安装器在装之前会先把存量的 `$TARGET.bak.*` **搬**进备份根
（只搬不删、逐条打印），运维按新路径找旧快照即可。

⚠ 1.5.0 及更早版本的安装器仍把备份留在扫描树里（`.../flute.bak.<时间戳>`）；用它们的
`install.sh` 回滚后，务必手工把那个备份目录移出 `plugins/` 树，否则下一次启动仍会加载旧代码。

也可以直接装上一个发布的版本（版本目录不覆盖，老版本的 `install.sh` 一直可取）：

```bash
curl -fsSL "$BASE/adapters/hermes/<旧版本>/install.sh" | bash -s -- "$BASE"
```

两种方式都要**重启网关后生效**。

## 发一个新版本

1. 适配器源码里改 `ADAPTER_VERSION`，**同时**改 `plugin.yaml` 的 `version`（两处必须一致）
2. 建目录 `adapters/hermes/<新版本>/`，放适配器文件与 `install.sh`，
   写 `NOTES.md`（第一行 `summary: …` 会进清单的 `notes`）
3. 生成清单（sha256 按磁盘现算，版本四处同源核对通过才写）：
   ```bash
   python3 scripts/build_adapter_manifest.py --write --from <适配器源码目录> \
       --released-at <YYYY-MM-DD> hermes <新版本>
   ```
4. 自检（CI 里同一条命令）：
   ```bash
   python3 scripts/build_adapter_manifest.py --check
   ```
5. 重启服务后按上面「验证」一节过一遍

`--check` 会拦这些情况：`ADAPTER_VERSION` / `plugin.yaml` / 目录名 / 清单版本
四处不一致；清单登记的 sha256 与磁盘文件不一致；清单缺字段或文件名不安全；
`protocol_min` 大于 `protocol_max`。
