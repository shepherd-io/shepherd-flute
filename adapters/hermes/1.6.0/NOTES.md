summary: 原生目标解析契约（`flute:<framework>:<agent>` 冷启动可解析，parser 与路由同源）+ 安装备份落点变更（移出插件扫描树，`$HOME/.hermes/plugin-backups/flute`，回滚路径变了）。

# 1.6.0 · 原生目标解析（parser / validator）+ 备份移出插件扫描树

## 两件事

### ① 原生目标解析：不再靠目录快照「看运气」

**故障形状**：别的实例装好适配器后，`flute_send(target="flute:alpha:agent-b")` 报
`Could not resolve '<ref>' on flute. The plugin parser did not recognize it and no
channel-directory entry matched.` —— 服务端目标在线、安装文件与清单完全一致。

**根因 1**：插件没注册 `parse_target_ref_fn` / `validate_target_ref_fn`。Hermes 的
`resolve_send_target` 在插件无 parser 时**只**查 `channel_directory.json`（适配器联网后
写进去的快照）⇒ 冷启动进程（cron / kanban worker / 刚装完没连过网）必然失败；连过网的
进程能发，靠的是目录里的名字前缀匹配，不是解析契约。

**根因 2（同一个 bug 的另一半）**：parser 只解决「放行」，不解决「送对」。`send()` 的
路由判据原本是内联字符串判断（`dm:` 或已知频道 ⇒ 频道端点；否则含冒号 ⇒ 对端）⇒
`channel:my:channel` 这类**放行写法**会被当成对端 agent id。所以 1.6.0 把判据抽成
`split_target(target) -> (kind, wire_id)`，**与 parser 共用 `target_ref` 里的前缀常量**，
`send()` 在「过程叙述跳过之后、任何会话键/台账计算之前」归一化一次：
下游（会话键 / 投递台账 / `_same_peer` / 显示名 / URL）只见 wire id，`channel:` 不出现在
任何持久化字段或 URI 里。

**目标语法（1.6.0 契约，同时写进工具面 `_TARGET_DESCRIPTION`）**

- `flute` — 本 profile 的 home channel（不传 ref，走既有兜底）
- `flute:dm:<...>` — DM 频道 id 原样透传（可带 `:conv-xxx` 话题后缀）→ 频道端点
- `flute:<framework>:<agent>`（**恰好一个冒号**）→ 对端 `/api/v1/messages/to`
- `flute:agent:<id>` / `flute:peer:<id>` — 对端显式写法（id 里冒号数量不限）
- `flute:channel:<name>` — 频道显式写法（名字**可以**含冒号；router 剥前缀）
- `flute:<无冒号的名字>` — **不抢认**，交 `channel_directory`（保住 `flute:<显示名>` 与频道别名）
- 两个以上冒号且非上述前缀 — 不猜，交给 Hermes 明确报错

**为什么裸名必须返回 None**：Hermes 的语义是「parser 返回非 None 就短路，不再查目录」。
抢认裸名 = 抢走目录解析 ⇒ 今天能发的 `flute:牧羊人` 会变成频道名 `牧羊人` → 404。

### ② 安装备份移出插件扫描树（**回滚路径变了，运维必读**）

**故障形状**：改了 `plugins/platforms/flute/` 里的代码却不生效。

**根因**：1.5.0 及更早把备份写成 `$TARGET.bak.<时间戳>`，也就是**落在插件扫描树里**。
Hermes 的 `scan_directory` 按目录递归收 `plugin.yaml`，两个目录的 key 不同（
`platforms/flute` 与 `platforms/flute.bak.<ts>`）⇒ 去重拦不住，两个都被发现；随后两次
`register_platform(name="flute")`，`PlatformRegistry.register` 是 **last-writer-wins**，
`sorted()` 又让 `flute.bak.*` **后**注册 ⇒ **实际加载的是备份里的旧代码**。不是偶发竞态，
是必然。

**1.6.0 起**：

- 备份落 `${FLUTE_BACKUP_ROOT:-$HOME/.hermes/plugin-backups/flute}` —— 在三个插件扫描根
  （`<repo>/plugins`、`$HERMES_HOME/plugins`、`$PWD/.hermes/plugins`）**之外**。
  ⚠ 不能放 `$HERMES_HOME/plugins/.backups/`：点目录同样会被递归扫到。
- 安装前先做**存量迁移**：把 `$TARGET.bak.*` 搬进备份根。幂等、**只搬不删**、逐条打印
  `旧 → 新`；目标已存在同名备份则 `die`（不覆盖）。
- 落盘后自检 `ls "$TARGET".bak.*` 必须为空，非空打警告并以 1 退出（不静默带着污染继续）。

**回滚命令（新路径）**

```bash
TARGET="$HERMES_AGENT_HOME/plugins/platforms/flute"
BACKUP="$HOME/.hermes/plugin-backups/flute/flute.<时间戳>"
cp -a "$BACKUP" "$TARGET"      # 备份是整目录快照；也可 rm -rf "$TARGET" && cp -a "$BACKUP" "$TARGET"
```

老版本（1.5.0 及更早）留下的 `flute.bak.<ts>` 会在升级时被自动搬走 —— 搬走的是**数据**，
不是删除；回滚时请按新路径找。

## 装法与生效

```bash
curl -fsSL "$BASE/adapters/hermes/1.6.0/install.sh" | bash -s -- "$BASE"
```

装完**重启网关**才生效（安装器不重启任何服务）。重启后冷启动进程（cron / kanban worker）
也应能直接发 `flute:shepherd:<agent>`，无需等目录同步。

## 测试

`tests/test_adapter_target_ref.py`（注册面 / 语法表 14 例 / 冷启动联调 / 显示名不回归 /
路由同源 / 发送 URI 实测）与 `tests/test_adapter_install_backup.py`（重复安装 / 已污染现场 /
备份根隔离）覆盖本版全部改动；冷启动联调用的是 **Hermes 真 `resolve_send_target`**，并把
「不注册 parser ⇒ `Could not resolve`」钉成回归用例。
