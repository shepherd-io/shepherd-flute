#!/usr/bin/env bash
# install.sh — 牧笛（Flute Post）一键安装（六阶段）
#
# 目标形态 · Layout（产地根默认 $HOME/.shepherd-flute，可用 FLUTE_HOME 覆盖）
#   app/    git 检出（服务端代码；--dir 覆盖）
#   data/   SQLite 库 flute.db（--data-dir 覆盖；与运行期 FLUTE_DATA_DIR 同一处）
#   tools/  自取工具链（uv）
#   logs/   安装日志 install.log（落盘后整体脱敏）
#
# 阶段顺序（六阶段，固定）
#   prerequisites → repository → interpreter → dependencies → service → verify
#
# 三条不可让步的原则
#   1) 免 root：只写 $HOME 下的用户级路径；服务起**用户级** systemd 单元
#      （$HOME/.config/systemd/user/<单元名>.service）。需要 sudo 的项**显式提示**，
#      脚本不静默提权、不代跑 sudo。
#   2) 幂等：已有检出 / 解释器 / 单元**不重建**；单元内容与本次渲染不一致时**不覆盖**
#      （要覆盖走显式 --force）—— 重复执行只补差，末态一致。
#   3) 安全默认：绑定默认 127.0.0.1（对外监听必须显式 --host）。管理令牌
#      .admin_token 由服务端**首次启动**生成（权限 0600），安装器不代生成、不打印值。
#
# 解释器与工具链（免 sudo；自带优先，下载退到最后）
#   ① FLUTE_PYTHON 显式指定 → 直接用（仍校验版本，不符即硬报错）
#   ② 发现牧羊人 → 读 $SHEPHERD_HOME/install.json 的解释器（Python 3.14.7），
#      用它在**牧笛自己的目录**里建 venv（零下载）
#   ③ 牧笛自己的内置包（dist/shepherd-flute-bundle-*.tar.zst）→ 装成独立实例
#   ④ 全未命中 → 才回落「自取 uv + uv python install 3.14.7」（需要网络）
#   兜底：解释器自带 `-m venv`（依赖 ensurepip）。机器**有** python3 只是「可复用」，不是前提。
#   复用的只是**解释器**（必要时加 uv）：venv / websockets / data 永远在牧笛自己目录下。
#   只读牧羊人的 install.json 一个文件；**不读 Hermes 的任何目录**。
#
# 非交互（硬要求）
#   安装全程**不需要任何提问**。仅两处「问一句」，且都带 tty 判据：
#     · --uninstall 的确认（--yes 直答）
#     · --host 非回环地址时的对外监听确认
#   tty 判据用 `[ -t 0 ]`：`curl … | bash` 时 stdin 是脚本本身 ⇒ 判为非交互 ⇒
#   **不提问、不失败、不挂起**（口径与上游框架、Hermes 官方安装器一致）。
#
# HOME 守卫（`$HOME` 与登录 home 不一致）
#   systemd 用户管理器只搜**登录 home**（按 passwd 取）下的单元目录。若 `$HOME` 被
#   改写（子进程被换了 HOME / 容器 / CI / `su` 不带 `-l` / `sudo bash`），默认单元
#   目录会落到 systemd **搜不到**的地方 —— 症状是最后阶段报一个看不懂的 rc=1。
#   本安装器：默认语义**不变**（仍按 `$HOME`）；未显式 `--unit-dir` 且两者不一致时，
#   **落盘前**显式告警，并给一条可复制的修正命令（不改用登录 home —— 不擅自改语义）。
#   判据取 passwd（**不读** `$HOME`）；判不出登录 home 时不猜、不告警。
#
# 用法 · Usage
#   bash scripts/install.sh                          # 装到 $HOME/.shepherd-flute，绑 127.0.0.1:8765
#   bash scripts/install.sh --host 0.0.0.0           # 显式对外监听
#   bash scripts/install.sh --dir D --port N --no-enable
#   bash scripts/install.sh doctor                   # 自检（只读，不修）
#   bash scripts/install.sh --uninstall [--purge] [--yes]
#
# 选项
#   --dir DIR        检出落点（默认 $FLUTE_HOME/app）
#   --data-dir DIR   数据目录（默认 $FLUTE_HOME/data）
#   --host HOST      绑定地址（默认 127.0.0.1）
#   --port N         HTTP 端口（默认 8765）
#   --ws-port N      WS 端口（默认 = HTTP 端口 + 1）
#   --unit-name NAME 用户级单元名（默认 shepherd-flute）
#   --unit-dir DIR   单元落盘目录（默认 $HOME/.config/systemd/user；`$HOME` 与
#                    登录 home 不一致时会告警并给修正命令 —— 见「HOME 守卫」）
#   --repo-url URL   仓库来源（默认 $FLUTE_REPO_URL；都没有则用本脚本所在检出）
#   --no-enable      只落单元，不 enable --now（不启动、不验收运行态）
#   --dry-run        只说明会做什么，不落盘
#   --uninstall      停服务 + 删单元（**保留数据**）
#   --purge          与 --uninstall 同用：连数据目录一起删（需显式给出）
#   --force          单元内容与既有不同时覆盖（默认只告警、不覆盖）
#   --yes            对确认类提问直答「是」
#   --lang zh|en     安装提示语言（默认 en；也可用 FLUTE_INSTALL_LANG）
#   -h | --help
#
# doctor（只读 · 不自动修）
#   一行一检查 `[OK]/[WARN]/[FAIL] <检查项> — <结论>`；非 OK 附**一条**修复命令。
#   退出码：无 FAIL ⇒ 0；有 FAIL ⇒ 1。
#   检查项：检出 / 解释器 / 运行期依赖 / 数据目录 / 管理令牌 / 服务单元 /
#           服务状态 / 端口连通 / API 探活（GET /api/v1/protocol 期望 200）
#   管理令牌（.admin_token）由服务**初次启动**生成 ⇒ 只有「运行态检查确实执行了且本单元
#   active」时缺席才算 FAIL；`--no-enable` 下只 skip，「还没起过」只 WARN —— 派生现象不冒充缺陷。
#
# 环境变量
#   FLUTE_HOME              产地根（默认 $HOME/.shepherd-flute）
#   FLUTE_REPO_URL          仓库来源（等价 --repo-url）
#   FLUTE_UV_URL            自取 uv 的地址（可给本地路径 / file://，离线与测试用）
#   FLUTE_UV_SHA256         该下载物的期望 SHA256（默认取 pin 表）
#   FLUTE_UV_MIRROR         镜像基址：主源不可达时改用 <MIRROR>/<sha256>/<产物名>
#   FLUTE_PYTHON            指定解释器（必须自报 Python 3.14.7；不符即报错退出）
#   FLUTE_BUNDLE            指定牧笛内置包路径（默认：安装器旁 dist/ → 检出 dist/ → 发布地址）
#   SHEPHERD_HOME           牧羊人产地根（默认 $HOME/.shepherd）—— 只读它的 install.json
#   FLUTE_DEPS_ONLINE=1     显式改走联网装依赖（默认先试本地 uv cache；
#                           cache 不满足时**告知后**自动改走联网，不静默下载）
#   FLUTE_INSTALL_VERBOSE=1 不折叠子进程输出（CI / 排障）
#
# 退出码: 0 = 成功（doctor：无 FAIL）; 1 = 安装失败 / doctor 有 FAIL;
#         2 = 用法或环境错误（**在任何落盘之前**退出）
set -uo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "$(readlink -f -- "${BASH_SOURCE[0]}")")" && pwd)"
SCRIPT_REPO="$(cd -- "$SCRIPT_DIR/.." 2>/dev/null && pwd)"

# ── 默认值 ────────────────────────────────────────────────────────────
APP_DIR=""
DATA_DIR=""
HOST="127.0.0.1"
PORT="8765"
WS_PORT=""
UNIT_NAME="shepherd-flute"
UNIT_DIR=""
UNIT_DIR_GIVEN=0      # 是否**显式**给了 --unit-dir（决定 HOME 守卫要不要唠叨）
REPO_URL=""
ENABLE=1
DRY_RUN=0
DOCTOR=0
UNINSTALL=0
PURGE=0
FORCE=0
ASSUME_YES=0
VERBOSE="${FLUTE_INSTALL_VERBOSE:-0}"
INSTALL_LANG="${FLUTE_INSTALL_LANG:-}"
INSTALL_LANG_EXPLICIT=0
[ -n "$INSTALL_LANG" ] && INSTALL_LANG_EXPLICIT=1

# Generated English message catalog for exact installer format strings.
declare -A FLUTE_I18N_EN=(
  ["⛔ 自取 uv 失败：%s\\n"]="⛔ Failed to fetch uv: %s\\n"
  ["   ✅ 复用 pinned uv（%s）→ %s\\n"]="   ✅ Reusing pinned uv (%s) → %s\\n"
  ["   ℹ️  复用本机 uv: %s（%s）\\n"]="   ℹ️  Reusing system uv: %s (%s)\\n"
  ["   ✅ 自取 uv %s（%s）→ %s\\n"]="   ✅ Fetched uv %s (%s) → %s\\n"
  ["⛔ 自取 Python %s 失败：uv 下载托管解释器未成功（网络不可达 / 托管目录不可写）\\n"]="⛔ Failed to fetch Python %s: uv could not download the managed interpreter (network unreachable / managed directory not writable)\\n"
  ["⛔ 自取 Python %s 失败：解析不到可执行的解释器\\n"]="⛔ Failed to fetch Python %s: no executable interpreter found\\n"
  ["   ⚠️  发布地址的牧笛内置包没有 pinned 摘要 ⇒ 拒绝下载（不校验的产物不装）\\n"]="   ⚠️  Published Flute bundle has no pinned digest ⇒ refusing download (unverified artifacts are not installed)\\n"
  ["      ➜ 离线部署：在联网机 bash scripts/bundle/build.sh --pin，把产物与 .sha256 一起带过去\\n"]="      ➜ Offline deployment: on a networked machine run bash scripts/bundle/build.sh --pin, then carry the artifact and .sha256\\n"
  ["   ℹ️  [dry-run] 将下载牧笛内置包（pinned 摘要）: %s\\n"]="   ℹ️  [dry-run] Will download the Flute bundle (pinned digest): %s\\n"
  ["   ⏳ 下载牧笛内置包（%s）… "]="   ⏳ Downloading Flute bundle (%s)… "
  ["   ➜ 下载失败：离线 / 内网环境请用 FLUTE_BUNDLE=<本地文件> 显式给出\\n"]="   ➜ Download failed: use FLUTE_BUNDLE=<local file> for offline / intranet installs\\n"
  ["   ⛔ 牧笛内置包摘要不符：实得 %s，pin 期望 %s\\n"]="   ⛔ Flute bundle digest mismatch: got %s, pin expected %s\\n"
  ["⛔ FLUTE_BUNDLE 指向的文件不存在：%s\\n"]="⛔ FLUTE_BUNDLE points to a missing file: %s\\n"
  ["⛔ 校验失败：本机既无 sha256sum 也无 shasum，无法校验内置包完整性\\n"]="⛔ Verification failed: neither sha256sum nor shasum is available to verify the bundle\\n"
  ["⛔ 内置包摘要不符：%s 实得 %s，pin 期望 %s —— 产物被截断或篡改，拒绝解压\\n"]="⛔ Bundle digest mismatch: %s got %s, pin expected %s — artifact truncated or tampered with; refusing to extract\\n"
  ["   ℹ️  内置运行时已在位（不重新解压）: %s\\n"]="   ℹ️  Bundled runtime already in place (not re-extracting): %s\\n"
  ["   ⚠️  内置包无发布 pin（bundle.sha256 为空）⇒ 仅做产物级 sha256 校验\\n"]="   ⚠️  Bundle has no release pin (bundle.sha256 is empty) ⇒ only artifact-level sha256 verification\\n"
  ["⛔ 解压内置包需要 zstd（Ubuntu/Debian: apt-get install zstd；macOS: brew install zstd）\\n"]="⛔ Extracting the bundle requires zstd (Ubuntu/Debian: apt-get install zstd; macOS: brew install zstd)\\n"
  ["⛔ 解压失败：归档损坏（此时才允许说「包坏了」）—— %s\\n"]="⛔ Extraction failed: archive is corrupt (only now is it fair to say \"bad package\") — %s\\n"
  ["⛔ 内置包不完整：dist/ 里缺 uv 的原始产物\\n"]="⛔ Incomplete bundle: dist/ is missing the uv artifact\\n"
  ["⛔ 内置包不完整：dist/ 里缺 Python 的原始产物\\n"]="⛔ Incomplete bundle: dist/ is missing the Python artifact\\n"
  ["⛔ 产物摘要不符：Python 压缩包与 pin 不一致（期望 %s）—— 产物与本安装器 pin 不匹配\\n"]="⛔ Artifact digest mismatch: Python archive does not match the pin (expected %s) — artifact and installer pin disagree\\n"
  ["⛔ 产物摘要不符：uv 压缩包与 pin 不一致（期望 %s）\\n"]="⛔ Artifact digest mismatch: uv archive does not match the pin (expected %s)\\n"
  ["⛔ 解压失败：uv 归档损坏\\n"]="⛔ Extraction failed: uv archive is corrupt\\n"
  ["⛔ 解压失败：Python 归档损坏\\n"]="⛔ Extraction failed: Python archive is corrupt\\n"
  ["⛔ 内置解释器自证不符：自报「%s」，pin 要求 Python %s\\n"]="⛔ Bundled interpreter self-check failed: reports \"%s\", pin requires Python %s\\n"
  ["   ✅ 内置运行时已落地：Python %s → %s · uv → %s\\n"]="   ✅ Bundled runtime installed: Python %s → %s · uv → %s\\n"
  ["   ✅ 内置 uv 与离线 cache 已落地：%s（解释器仍用牧羊人的）\\n"]="   ✅ Bundled uv and offline cache installed: %s (using Shepherd's interpreter)\\n"
  ["⛔ FLUTE_PYTHON 指向的解释器不存在 / 不可执行：%s\\n"]="⛔ FLUTE_PYTHON interpreter does not exist / is not executable: %s\\n"
  ["   显式指定必须可用 —— 改指向 3.14.7 的解释器，或去掉 FLUTE_PYTHON 让安装器自行发现。\\n"]="   An explicit interpreter must be usable — point it to Python 3.14.7, or unset FLUTE_PYTHON to let the installer discover one.\\n"
  ["⛔ FLUTE_PYTHON 版本不符：%s 自报「%s」，本安装器要求 Python %s\\n"]="⛔ FLUTE_PYTHON version mismatch: %s reports \"%s\", this installer requires Python %s\\n"
  ["   版本必须与安装器的 pin 一致（否则装出来的实例与声明不符）；\\n"]="   The version must match the installer pin (otherwise the installed instance differs from its declaration);\\n"
  ["   改指向 3.14.7 的解释器，或去掉 FLUTE_PYTHON 让安装器自行发现（牧羊人 → 内置包 → 自取）。\\n"]="   point it to Python 3.14.7, or unset FLUTE_PYTHON (Shepherd → bundle → self-fetch).\\n"
  ["   ℹ️  解释器来源：FLUTE_PYTHON 显式指定（Python %s）→ %s\\n"]="   ℹ️  Interpreter source: FLUTE_PYTHON (Python %s) → %s\\n"
  ["   ✅ 复用牧羊人解释器 %s（%s）\\n"]="   ✅ Reusing Shepherd interpreter %s (%s)\\n"
  ["      只借解释器：venv / websockets / data 全部由牧笛自己在 %s 下创建\\n"]="      Interpreter only: venv / websockets / data are created by Flute under %s\\n"
  ["   ℹ️  未发现可复用的牧羊人：%s\\n"]="   ℹ️  No reusable Shepherd found: %s\\n"
  ["   ℹ️  解释器来源：牧笛自有 tools/（%s）\\n"]="   ℹ️  Interpreter source: Flute's own tools/ (%s)\\n"
  ["   ℹ️  解释器来源：牧笛内置包 %s（解压 → %s）\\n"]="   ℹ️  Interpreter source: Flute bundle %s (extract → %s)\\n"
  ["   ⚠️  无牧羊人、无内置包 ⇒ 回落到「自取 uv + uv python install %s」（需要网络）\\n"]="   ⚠️  No Shepherd and no bundle ⇒ falling back to \"fetch uv + uv python install %s\" (requires network)\\n"
  ["\\n🌐 Language / 语言: 1) 中文  2) English [2]: "]="\\n🌐 Language / 语言: 1) 中文  2) English [2]: "
  ["未知参数: %s（-h 看用法）\\n"]="Unknown option: %s (see -h for usage)\\n"
  ["⛔ --port 必须是数字（得到 \"%s\"）\\n"]="⛔ --port must be numeric (got \"%s\")\\n"
  ["⛔ --ws-port 必须是数字（得到 \"%s\"）\\n"]="⛔ --ws-port must be numeric (got \"%s\")\\n"
  ["⛔ --port 超出端口范围（1-65535）: %s\\n"]="⛔ --port is out of range (1-65535): %s\\n"
  ["⛔ --ws-port 超出端口范围（1-65535）: %s\\n"]="⛔ --ws-port is out of range (1-65535): %s\\n"
  ["⛔ --port 与 --ws-port 不能相同（%s）—— HTTP 与 WS 是两个监听口\\n"]="⛔ --port and --ws-port must differ (%s) — HTTP and WS are separate listeners\\n"
  ["⛔ --host 不能为空\\n"]="⛔ --host must not be empty\\n"
  ["⛔ --unit-name 必须是非空、不含 \"/\" 的单元名（得到 \"%s\"）\\n"]="⛔ --unit-name must be non-empty and must not contain \"/\" (got \"%s\")\\n"
  ["⛔ --purge 只能与 --uninstall 同用（它决定「数据留不留」，不是独立动作）\\n"]="⛔ --purge can only be used with --uninstall (it decides whether data is kept, not an action by itself)\\n"
  ["   用法错误（exit 2）。\\n"]="   Usage error (exit 2).\\n"
  ["⛔ --uninstall 与 --dry-run 不能同用（卸载要么真做、要么别调）\\n"]="⛔ --uninstall and --dry-run cannot be combined (uninstall is either real or not attempted)\\n"
  ["   ℹ️  [dry-run] 将 %s\\n"]="   ℹ️  [dry-run] Will %s\\n"
  ["❌ (rc=%s，详见 %s)\\n"]="❌ (rc=%s; see %s)\\n"
  ["⚠️  \$HOME 与登录 home 不一致：systemd 用户管理器只搜「登录 home」下的单元目录\\n"]="⚠️  \$HOME differs from the login home: the systemd user manager only searches unit directories under the login home\\n"
  ["     登录 home = %s\\n"]="     Login home = %s\\n"
  ["     单元将落到 = %s\\n"]="     Unit will be written to = %s\\n"
  ["     ⇒ systemd 搜不到该目录 ⇒ systemctl --user enable --now 会在最后阶段失败（rc=1）\\n"]="     ⇒ systemd cannot find that directory ⇒ systemctl --user enable --now will fail at the final stage (rc=1)\\n"
  ["     修正（默认语义不变，显式指定落点）：\\n"]="     Fix (default semantics unchanged; pass an explicit location):\\n"
  ["     （本机亦无用户级 systemd ⇒ 服务不会常驻，其余可用）\\n"]="     (No user systemd here either ⇒ the service will not persist; everything else works)\\n"
  ["       修复: %s\\n"]="       Fix: %s\\n"
  ["[skip] 管理令牌 — 缺 %s（本轮未启动服务：--no-enable ⇒ 服务端首启时生成）\\n"]="[skip] Admin token — missing %s (service not started this run: --no-enable ⇒ generated on first server start)\\n"
  ["\\n🩺 牧笛 doctor · 自检（只读 · 不自动修）\\n"]="\\n🩺 Flute doctor · self-check (read-only · no automatic fixes)\\n"
  ["   检出: %s\\n"]="   Checkout: %s\\n"
  ["   数据: %s\\n"]="   Data: %s\\n"
  ["   单元: %s\\n"]="   Unit: %s\\n"
  ["   监听: %s:%s（WS %s）\\n\\n"]="   Listen: %s:%s (WS %s)\\n\\n"
  ["\\n小计: %s 项 FAIL / %s 项 WARN\\n"]="\\nTotal: %s FAIL / %s WARN\\n"
  ["结论: 无 FAIL ⇒ 退出码 0\\n"]="Result: no FAIL ⇒ exit 0\\n"
  ["结论: 有 FAIL ⇒ 退出码 1（上面每条 FAIL 都附了一条修复命令）\\n"]="Result: FAIL present ⇒ exit 1 (each FAIL above includes a repair command)\\n"
  ["\\n▶ 卸载牧笛（单元 %s）\\n"]="\\n▶ Uninstalling Flute (unit %s)\\n"
  ["   已取消（未做任何改动）\\n"]="   Cancelled (no changes made)\\n"
  ["   ℹ️  %s.service 未注册 ⇒ 无服务可停\\n"]="   ℹ️  %s.service is not registered ⇒ no service to stop\\n"
  ["   ℹ️  无用户级 systemd ⇒ 跳过停服务（只删单元文件）\\n"]="   ℹ️  No user systemd ⇒ skipping service stop (removing unit file only)\\n"
  ["   ✅ 已删除单元: %s\\n"]="   ✅ Removed unit: %s\\n"
  ["   ℹ️  单元文件不存在: %s\\n"]="   ℹ️  Unit file does not exist: %s\\n"
  ["   ✅ 已删除数据目录: %s\\n"]="   ✅ Removed data directory: %s\\n"
  ["   ℹ️  数据保留在: %s（要连数据一起删 ⇒ 加 --purge）\\n"]="   ℹ️  Data kept at: %s (add --purge to remove it too)\\n"
  ["   ℹ️  数据目录本就不存在: %s\\n"]="   ℹ️  Data directory already absent: %s\\n"
  ["   检出保留在: %s（含 .admin_token；需要时自行删除）\\n"]="   Checkout kept at: %s (contains .admin_token; remove it yourself if needed)\\n"
  ["\\n✅ 卸载完成\\n"]="\\n✅ Uninstall complete\\n"
  ["   ℹ️  已改用 127.0.0.1（要对外监听：重跑并答 y，或加 --yes）\\n"]="   ℹ️  Switched to 127.0.0.1 (to listen publicly: re-run and answer y, or add --yes)\\n"
  ["   ℹ️  非交互且未加 --yes ⇒ 按给定地址 %s 继续（对外监听请自行确认网络边界）\\n"]="   ℹ️  Non-interactive without --yes ⇒ continuing with %s (verify your network boundary before exposing it)\\n"
  ["⛔ 缺少必需前提（一次列全）：\\n"]="⛔ Missing required prerequisites (all listed):\\n"
  ["⚠️  降级项（不阻断安装）：\\n"]="⚠️  Degraded items (do not block installation):\\n"
  ["⛔ 端口 %s 已被占用，且持有者不是 %s.service\\n"]="⛔ Port %s is in use, and the owner is not %s.service\\n"
  ["   换端口：--port <空闲端口>；或先停掉占用者\\n"]="   Change port: --port <free port>; or stop the current owner\\n"
  ["   ⚠️  linger 未开：注销后用户级服务会随之停止。需要时自行执行（本脚本不静默提权）：\\n"]="   ⚠️  linger is off: user services stop at logout. Run this yourself if needed (this script never escalates silently):\\n"
  ["   ✅ 前提检查通过（git；uv 与 Python 由安装器自取或复用本机）\\n"]="   ✅ Prerequisites OK (git; uv and Python are fetched or reused by the installer)\\n"
  ["⛔ 未指定仓库来源：请用 --repo-url 或设 FLUTE_REPO_URL（本脚本不在 git 检出内）\\n"]="⛔ No repository source: use --repo-url or set FLUTE_REPO_URL (script is not inside a git checkout)\\n"
  ["⛔ %s 已存在且不是 git 检出 —— 拒绝覆盖（换个 --dir，或自行处理该目录）\\n"]="⛔ %s exists and is not a git checkout — refusing to overwrite (use another --dir or handle that directory yourself)\\n"
  ["   ℹ️  复用既有检出（不重新 clone、不动任何本地改动）: %s\\n"]="   ℹ️  Reusing existing checkout (no re-clone, no local changes touched): %s\\n"
  ["   ℹ️  从 %s 取代码 → %s\\n"]="   ℹ️  Fetching code from %s → %s\\n"
  ["⛔ 仓库拉取失败：%s 取不下来（网络不可达 / 地址错误 / 无权限）\\n"]="⛔ Repository fetch failed: cannot fetch %s (network unreachable / wrong URL / no permission)\\n"
  ["⛔ 拉下来的检出里没有 server.py —— 仓库地址不对？\\n"]="⛔ The fetched checkout has no server.py — wrong repository URL?\\n"
  ["⛔ 既有解释器版本不符：%s 自报「%s」，pin 要求 Python %s\\n"]="⛔ Existing interpreter version mismatch: %s reports \"%s\", pin requires Python %s\\n"
  ["   ➜ 重建：rm -rf %s 后重跑本安装器\\n"]="   ➜ Rebuild: rm -rf %s, then re-run this installer\\n"
  ["   ℹ️  复用既有解释器: %s（Python %s）\\n"]="   ℹ️  Reusing existing interpreter: %s (Python %s)\\n"
  ["   ➜ 修复: %s\\n"]="   ➜ Fix: %s\\n"
  ["⛔ venv 解释器自证不符：%s 自报「%s」，pin 要求 Python %s\\n"]="⛔ venv interpreter self-check failed: %s reports \"%s\", pin requires Python %s\\n"
  ["   ✅ 解释器就绪：%s（Python %s · 来源 %s）\\n"]="   ✅ Interpreter ready: %s (Python %s · source %s)\\n"
  ["Ubuntu/Debian: sudo apt-get install -y python3-venv；或改用 uv（curl -LsSf https://astral.sh/uv/install.sh | sh）后重跑"]="Ubuntu/Debian: sudo apt-get install -y python3-venv; or install uv (curl -LsSf https://astral.sh/uv/install.sh | sh) and re-run"
  ["⛔ 检出里缺 requirements.txt: %s\\n"]="⛔ Checkout is missing requirements.txt: %s\\n"
  ["   ℹ️  FLUTE_DEPS_ONLINE=1 ⇒ 显式改走联网安装（不使用 uv cache）\\n"]="   ℹ️  FLUTE_DEPS_ONLINE=1 ⇒ explicitly using online installation (not uv cache)\\n"
  ["   ⏳ 离线装依赖（--offline · cache=%s）… "]="   ⏳ Installing dependencies offline (--offline · cache=%s)… "
  ["   ℹ️  依赖全部来自本地 uv cache（零网络请求）\\n"]="   ℹ️  All dependencies came from the local uv cache (zero network requests)\\n"
  ["↷ cache 不满足，换下一个\\n"]="↷ cache miss, trying the next one\\n"
  ["   ⚠️  本地 uv cache 不满足 %s（首次安装常见）⇒ 自动改走联网安装\\n"]="   ⚠️  Local uv cache cannot satisfy %s (common on first install) ⇒ switching to online installation\\n"
  ["   ⏳ 联网装依赖… "]="   ⏳ Installing dependencies online… "
  ["⛔ 离线依赖解析失败：%s 在可用的 uv cache 下装不上，联网也没成\\n"]="⛔ Offline dependency resolution failed: %s could not be installed from the available uv cache, and online installation also failed\\n"
  ["   ➜ 先确认网络可达 pypi.org；或显式联网重跑：FLUTE_DEPS_ONLINE=1\\n"]="   ➜ Check that pypi.org is reachable; or re-run explicitly online: FLUTE_DEPS_ONLINE=1\\n"
  ["   ➜ 离线部署：在联网机跑 bash scripts/bundle/build.sh --pin 重建内置包，再把 bundle 一起带过去\\n"]="   ➜ Offline deployment: run bash scripts/bundle/build.sh --pin on a networked machine and carry the bundle over\\n"
  ["   日志: %s\\n"]="   Log: %s\\n"
  ["   ℹ️  无可用 uv cache ⇒ 联网装依赖（uv pip install）\\n"]="   ℹ️  No usable uv cache ⇒ installing dependencies online (uv pip install)\\n"
  ["⛔ 依赖安装失败：uv pip install 未通过（日志: %s）\\n"]="⛔ Dependency installation failed: uv pip install failed (log: %s)\\n"
  ["⛔ 依赖安装失败：pip install 未通过（日志: %s）\\n"]="⛔ Dependency installation failed: pip install failed (log: %s)\\n"
  ["⛔ 解释器里 import websockets 失败 —— WS 长连接是 A2A 传输面，残缺实例不如不装\\n"]="⛔ Cannot import websockets in the interpreter — WS long connections are the A2A transport; a broken instance is worse than none\\n"
  ["   ✅ 依赖装齐（websockets %s）\\n"]="   ✅ Dependencies complete (websockets %s)\\n"
  ["   ℹ️  单元内容与本次渲染一致 ⇒ 不重写: %s\\n"]="   ℹ️  Unit content matches this render ⇒ not rewriting: %s\\n"
  ["   ✅ 已按 --force 覆盖单元: %s\\n"]="   ✅ Unit overwritten due to --force: %s\\n"
  ["   ⚠️  单元内容与本次渲染不同 ⇒ **不覆盖**（可能是你改过的）: %s\\n"]="   ⚠️  Unit content differs from this render ⇒ **not overwriting** (you may have edited it): %s\\n"
  ["       要按本次参数重写 ⇒ 加 --force；只看本次会渲染成什么 ⇒ bash %s doctor（静态面）/ 直接读上面三行参数\\n"]="       To rewrite from this run ⇒ add --force; to see what would be rendered ⇒ bash %s doctor (static checks) / read the three parameters above\\n"
  ["   ✅ 已落单元: %s\\n"]="   ✅ Unit written: %s\\n"
  ["   ℹ️  --no-enable：不启动。要启动：systemctl --user enable --now %s.service\\n"]="   ℹ️  --no-enable: not starting. To start: systemctl --user enable --now %s.service\\n"
  ["   ⚠️  无用户级 systemd ⇒ 单元已落盘但不启动。手动起：%s %s/server.py --host %s --port %s\\n"]="   ⚠️  No user systemd ⇒ unit written but not started. Start manually: %s %s/server.py --host %s --port %s\\n"
  ["⛔ 服务启动失败：systemctl --user enable --now %s.service 未通过\\n"]="⛔ Service start failed: systemctl --user enable --now %s.service failed\\n"
  ["   诊断: systemctl --user status %s.service；journalctl --user -u %s.service -n 50 --no-pager\\n"]="   Diagnose: systemctl --user status %s.service; journalctl --user -u %s.service -n 50 --no-pager\\n"
  ["   ⏳ 等服务监听 %s:%s …"]="   ⏳ Waiting for the service to listen on %s:%s …"
  ["⛔ 服务未在 20s 内监听 %s:%s —— 安装失败（单元与数据都留着，便于诊断）\\n"]="⛔ Service did not listen on %s:%s within 20s — installation failed (unit and data kept for diagnosis)\\n"
  ["[skip] 运行态检查（本次未启动服务：--no-enable 或无用户级 systemd）\\n"]="[skip] Runtime checks (service not started this run: --no-enable or no user systemd)\\n"
  ["⛔ 验收未通过：见上面 FAIL 行\\n"]="⛔ Verification failed: see FAIL lines above\\n"
)

# Translate exact printf format strings in English mode. Unknown formats pass through
# unchanged, so machine-readable output and internal printf calls are unaffected.
printf() {
  local _fmt="${1:-}"
  if [ "${INSTALL_LANG:-en}" = "en" ] && [ -n "$_fmt" ] && [[ -v "FLUTE_I18N_EN[$_fmt]" ]]; then
    _fmt="${FLUTE_I18N_EN[$_fmt]}"
  fi
  builtin printf "$_fmt" "${@:2}"
}


# ══ 运行时 pin · Runtime pins ══════════════════════════════════════════════
# 单一真源：uv / Python 的版本与摘要**只在本块出现**；各处引用这些变量，不另抄一份。
#
# ⚠️ 摘要是**现取真值**（不是占位、不是估计）：
#    · 与牧羊人仓 scripts/install.sh 的 pin 块**同源同值**（两个仓装的是同一份上游产物，
#      版本漂移时两处必须一起改；牧笛复用牧羊人解释器时，两边的 pin 必须逐字一致）；
#    · 换版本 = 换 URL + 换 sha256 + 换 entry，一起改。
UV_PIN_VERSION="0.12.3"
#: Python **精确到补丁号**。只写 `3.14` 不等于「统一到一个版本」—— uv 公共索引里 3.14
#: 只解析到 3.14.5，不同机器会拿到不同补丁号。按 sha256 钉住确定产物，版本号才有意义。
PY_PIN="3.14.7"
#: 与 PY_PIN 同值的完整版本号：**所有版本闸门一律用它**（不散落 major.minor 判断）
PY_PIN_VERSION="3.14.7"
#: 上游 python-build-standalone release 与产物（install_only_stripped，解压即可用）
PY_PIN_RELEASE="20260901"
PY_PIN_TARBALL="cpython-3.14.7+20260901-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz"
PY_PIN_SHA256="3959f92825141e04adf44982d3a83ee57af0877e893b0796e04c1468749d9b04"
#: 解压后的 store 目录名（bundle 的 facts.entry 与它一致）
PY_ENTRY="python-3.14.7-linux-x64"
UV_ENTRY="uv-0.12.3-linux-x64"
#: 打包目标（bundle 文件名 / 平台闸门）
BUNDLE_TARGET="linux-x64"
BUNDLE_UPSTREAM_TARGET="x86_64-unknown-linux-gnu"
#: 牧笛自身版本（与**协议版本**是两件事，不混用）
FLUTE_VERSION="0.2.0"
#: 内置运行时包版本（与产品版本解耦；只有 Python / uv / 依赖 pin 变了才升，
#:  产品版本升级时继续复用已发布的包，避免重复产物或覆盖旧包）
FLUTE_BUNDLE_VERSION="0.1.0"
#: 牧笛自身内置包的**发布摘要**（`scripts/bundle/bundle.sha256`；空 ⇒ 未发布 ⇒ 只做产物级校验）
FLUTE_BUNDLE_PIN_SHA256=""
# 发布地址（与内核的 https://shepherd-flow.io/dist 同一目录，文件名带 shepherd-flute- 前缀）
FLUTE_BUNDLE_URL_BASE="${FLUTE_BUNDLE_URL_BASE:-https://shepherd-flow.io/dist}"
#: 依赖装不上离线解析时**显式**改走联网（默认关：宁可失败，也不静默联网）
FLUTE_DEPS_ONLINE="${FLUTE_DEPS_ONLINE:-0}"

# 本机 → pin 表的 target 键（`<os>-<arch>`，Linux 另分 glibc / musl）。
# 不支持的平台 ⇒ 返回 1（调用方**明说**，不许静默降级成别的产物）。
uv_bootstrap_target() {
  local _os="" _arch="" _libc=""
  case "$(uname -s)" in
    Linux)  _os="linux" ;;
    Darwin) _os="darwin" ;;
    *) return 1 ;;
  esac
  case "$(uname -m)" in
    x86_64|amd64)  _arch="x86_64" ;;
    aarch64|arm64) _arch="aarch64" ;;
    *) return 1 ;;
  esac
  if [ "$_os" = "darwin" ]; then
    printf 'darwin-%s\n' "$_arch"
    return 0
  fi
  # Linux 分 glibc / musl：先看 `ldd --version` 自报，再落到 musl 动态加载器文件是否存在
  # （两者都指向 musl 才选 musl）。
  _libc="$(ldd --version 2>&1 || true)"
  case "$_libc" in
    *musl*) printf 'linux-%s-musl\n' "$_arch"; return 0 ;;
  esac
  if compgen -G '/lib/ld-musl-*.so.1' >/dev/null 2>&1; then
    printf 'linux-%s-musl\n' "$_arch"
    return 0
  fi
  printf 'linux-%s\n' "$_arch"
}

# 填 UV_PIN_URL / UV_PIN_SHA256（按 target 键）。未知 target ⇒ 返回 1。
uv_pin_for_target() {
  UV_PIN_URL=""
  UV_PIN_SHA256=""
  local _file=""
  case "$1" in
    linux-x86_64)
      _file="uv-x86_64-unknown-linux-gnu.tar.gz"
      UV_PIN_SHA256="600cf9a742aca00d292673b16b5acffaa7b8c269a364ad0c2e79498dcb1fe101" ;;
    linux-aarch64)
      _file="uv-aarch64-unknown-linux-gnu.tar.gz"
      UV_PIN_SHA256="bb66cb52e7b1823aed1183630d8d8e5c958840d584a4c55ec10a4cfc168dcca2" ;;
    linux-x86_64-musl)
      _file="uv-x86_64-unknown-linux-musl.tar.gz"
      UV_PIN_SHA256="0643b9fb8c9fb27458e709ce6ff939695013c41975ff7b02d3f3b138d8d4bdb3" ;;
    linux-aarch64-musl)
      _file="uv-aarch64-unknown-linux-musl.tar.gz"
      UV_PIN_SHA256="fa513fca1eb2913334c944fe9adbdd410274a1cbe8dd05d03699a9eb85311d4e" ;;
    darwin-x86_64)
      _file="uv-x86_64-apple-darwin.tar.gz"
      UV_PIN_SHA256="4c9f52262a14da336e4a42ed24992d12d0c956acde87619e4611d321dffa602b" ;;
    darwin-aarch64)
      _file="uv-aarch64-apple-darwin.tar.gz"
      UV_PIN_SHA256="546f7f8a6c70ff13a3a9d2bc958db3427298cebf3e0cb756f9177133b7068843" ;;
    *) return 1 ;;
  esac
  UV_PIN_URL="https://github.com/astral-sh/uv/releases/download/$UV_PIN_VERSION/$_file"
  return 0
}

# 自取**是否可行**（不真下载，只判静态条件）：本平台在 pin 表内 + 有下载工具。
uv_self_fetch_available() {
  uv_bootstrap_target >/dev/null 2>&1 || return 1
  command -v curl >/dev/null 2>&1 || command -v wget >/dev/null 2>&1 || return 1
  return 0
}

# ensure_uv 的**本次运行幂等壳**：解析一次就够，失败也记住 —— 不在后续阶段二次下载。
# 为什么需要它：阶段 3 在「复用既有解释器」时早退，$UV_CMD 可能从未解析；阶段 4 若
# 因此走 pip 兜底，uv 建的 venv（不含 pip）必失败 —— 幂等重跑就会毁在这一点上。
UV_ATTEMPTED=0
ensure_uv_once() {
  [ -n "$UV_CMD" ] && return 0
  [ "$UV_ATTEMPTED" -eq 1 ] && return 1
  UV_ATTEMPTED=1
  ensure_uv
}

# 自取失败的四类文案（下载 / 校验 / 解包 / 不可执行）**可辨**，不把底层工具输出抛给用户。
uv_fail() { printf '⛔ 自取 uv 失败：%s\n' "$1" >&2; }

# 一次下载（curl 优先，wget 兜底）。<url> 可为 http(s) / file:// / **本地路径**。
uv_fetch() {  # <url> <out>
  local _u="$1"
  case "$_u" in
    *://*) : ;;
    *) _u="file://$(readlink -f -- "$_u" 2>/dev/null || printf '%s' "$_u")" ;;
  esac
  if command -v curl >/dev/null 2>&1; then
    curl -LsSf "$_u" -o "$2"
  elif command -v wget >/dev/null 2>&1; then
    wget -q -O "$2" "$_u"
  else
    return 127
  fi
}

uv_sha256() {  # <file> → 摘要（无工具 ⇒ 空）
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" 2>/dev/null | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" 2>/dev/null | cut -d' ' -f1
  fi
}

# 自取 pinned uv（免 sudo）。落点：$FLUTE_HOME/tools/uv-<版本>-<target>/uv。
#   ① 机器上已有 uv（PATH）⇒ 直接复用（不重复下载）；
#   ② 否则取 pinned 产物 → **SHA256 校验** → 解包 → 装进私有 store → 试跑验证。
# 成功后被调用方通过 $UV_CMD 使用；失败返回 1 并已打印**分因**文案。
UV_CMD=""
ensure_uv() {
  [ -n "$UV_CMD" ] && return 0
  # ① pin 产物优先：牧羊人的 uv / 牧笛内置包里的 uv（都是 0.12.3 的上游产物，
  #    与 Python 的 pin 同源）。只借工具本身 —— 不读它的 venv / 依赖 / 数据。
  local _hint="" _hv=""
  for _hint in "${FLUTE_UV_HINT:-}" "$FLUTE_HOME/tools/$UV_ENTRY/uv"; do
    [ -n "$_hint" ] && [ -x "$_hint" ] || continue
    UV_CMD="$_hint"
    if "$UV_CMD" --version >/dev/null 2>&1; then
      _hv="$("$UV_CMD" --version 2>/dev/null | head -n 1)"
      printf '   ✅ 复用 pinned uv（%s）→ %s\n' "$_hv" "$UV_CMD"
      return 0
    fi
    UV_CMD=""
  done
  if command -v uv >/dev/null 2>&1; then
    UV_CMD="$(command -v uv)"
    printf '   ℹ️  复用本机 uv: %s（%s）\n' "$UV_CMD" "$("$UV_CMD" --version 2>/dev/null | head -n 1)"
    return 0
  fi
  local _target="" _store="" _entry="" _tmp="" _primary="" _mirror="" _expect="" _from="" _digest="" _unpacked=""
  if ! _target="$(uv_bootstrap_target)"; then
    uv_fail "本平台（$(uname -s) $(uname -m)）没有对应的 pinned 产物 —— 请自行安装 uv 后重跑：curl -LsSf https://astral.sh/uv/install.sh | sh"
    return 1
  fi
  if ! uv_pin_for_target "$_target"; then
    uv_fail "pin 表里没有 $_target 的产物 —— 请自行安装 uv 后重跑：curl -LsSf https://astral.sh/uv/install.sh | sh"
    return 1
  fi
  _store="$FLUTE_HOME/tools"
  _entry="$_store/uv-$UV_PIN_VERSION-$_target"
  UV_CMD="$_entry/uv"
  # 既有产物坏了（存在但跑不起来）⇒ 清掉重取（幂等只补差，不留坏产物）
  if [ -x "$UV_CMD" ] && ! "$UV_CMD" --version >/dev/null 2>&1; then
    rm -rf "$_entry"
  fi
  if [ ! -x "$UV_CMD" ]; then
    _expect="$UV_PIN_SHA256"
    [ -n "${FLUTE_UV_SHA256:-}" ] && _expect="$FLUTE_UV_SHA256"
    _primary="${FLUTE_UV_URL:-$UV_PIN_URL}"
    _mirror=""
    if [ -z "${FLUTE_UV_URL:-}" ] && [ -n "${FLUTE_UV_MIRROR:-}" ]; then
      _mirror="${FLUTE_UV_MIRROR%/}/$_expect/uv-$UV_PIN_VERSION-$_target.tar.gz"
    fi
    _tmp="$(mktemp -d 2>/dev/null || printf '%s/flute-uv.%s' "${TMPDIR:-/tmp}" "$$")"
    mkdir -p "$_tmp"
    if uv_fetch "$_primary" "$_tmp/uv.tar.gz"; then
      _from="$_primary"
    elif [ -n "$_mirror" ] && uv_fetch "$_mirror" "$_tmp/uv.tar.gz"; then
      _from="$_mirror"
    else
      rm -rf "$_tmp"
      uv_fail "下载失败：$_primary 取不下来（网络不可达 / 地址错误）${_mirror:+，镜像 $_mirror 同样失败}"
      return 1
    fi
    _digest="$(uv_sha256 "$_tmp/uv.tar.gz")"
    if [ -z "$_digest" ]; then
      rm -rf "$_tmp"
      uv_fail "校验失败：本机既无 sha256sum 也无 shasum，无法校验产物完整性"
      return 1
    fi
    if [ "$_digest" != "$_expect" ]; then
      rm -rf "$_tmp"
      uv_fail "校验失败：$_from 的 SHA256 与期望不符（期望 $_expect，实得 $_digest）—— 产物被篡改或来源不对，已拒绝"
      return 1
    fi
    if ! tar -xzf "$_tmp/uv.tar.gz" -C "$_tmp"; then
      rm -rf "$_tmp"
      uv_fail "解包失败：下载物不是有效的 tar.gz（传输被截断 / 产物损坏）"
      return 1
    fi
    _unpacked="$(find "$_tmp" -mindepth 1 -maxdepth 2 -name uv -type f | head -n 1)"
    if [ -z "$_unpacked" ]; then
      rm -rf "$_tmp"
      uv_fail "解包失败：压缩包里没有 uv 可执行文件"
      return 1
    fi
    mkdir -p "$_entry"
    mv "$_unpacked" "$UV_CMD"
    chmod +x "$UV_CMD"
    rm -rf "$_tmp"
    if ! "$UV_CMD" --version >/dev/null 2>&1; then
      uv_fail "不可执行：$UV_CMD 已落到私有 store 但跑不起来（架构不匹配 / 产物损坏）—— 已清理，重跑可重取"
      rm -rf "$_entry"
      UV_CMD=""
      return 1
    fi
  fi
  printf '   ✅ 自取 uv %s（%s）→ %s\n' "$UV_PIN_VERSION" "$_target" "$UV_CMD"
  return 0
}

# 自取 / 挑选 Python（免 sudo）。只取 major.minor，结果写入**全局 PY_PATH**（不走 stdout
# —— 本函数内部有 UI 输出，值通道与 UI 通道必须分离，否则 `uv venv --python "$(…)"`
# 会收到一段多行文本而报「No interpreter found at path」）。
# 顺序：uv 已托管的同 minor → 系统里同 minor → `uv python install`（uv 自己下载托管解释器）。
PY_PATH=""
bootstrap_python() {
  local _py=""
  PY_PATH=""
  _py="$("$UV_CMD" python find --managed-python "$PY_PIN" 2>/dev/null || true)"
  if [ -z "$_py" ]; then
    _py="$("$UV_CMD" python find --system --no-project "$PY_PIN" 2>/dev/null || true)"
  fi
  if [ -z "$_py" ]; then
    if ! run "自取 Python $PY_PIN" "$UV_CMD" python install --no-bin --no-registry "$PY_PIN"; then
      printf '⛔ 自取 Python %s 失败：uv 下载托管解释器未成功（网络不可达 / 托管目录不可写）\n' "$PY_PIN" >&2
      return 1
    fi
    _py="$("$UV_CMD" python find --managed-python "$PY_PIN" 2>/dev/null || true)"
  fi
  case "$_py" in
    *"
"*) _py="" ;;
  esac
  if [ -z "$_py" ] || [ ! -x "$_py" ]; then
    printf '⛔ 自取 Python %s 失败：解析不到可执行的解释器\n' "$PY_PIN" >&2
    return 1
  fi
  PY_PATH="$_py"
  return 0
}

# ══ 解释器来源 · Interpreter resolution ════════════════════════════════════
# 顺序（**自带优先，下载退到最后**；设计见牧羊人仓 docs/design/bundled-runtime.md 第八节）：
#   ① FLUTE_PYTHON 显式指定 → 直接用（仍校验版本；不符 ⇒ 硬报错，绝不悄悄换成别的）
#   ② 发现牧羊人 → 读 `$SHEPHERD_HOME/install.json`（SHEPHERD_HOME 环境变量优先，
#      缺省 `$HOME/.shepherd`），校验解释器自报 3.14.7
#   ③ 牧笛自己的内置包（`FLUTE_BUNDLE` / 安装器旁的 `dist/shepherd-flute-bundle-*.tar.zst`）
#   ④ 全未命中 → 才回落「自取 uv + `uv python install`」（现路径，需要网络）
#
# 边界：复用的是**解释器**（必要时加 uv 与离线 cache），**不是** venv、不是依赖、不是数据
# —— 牧笛的 venv 与 websockets 永远由它自己装在自己的目录下。
# 独立性：只读牧羊人的 `install.json` 这一个文件；**不读 Hermes 的任何目录**。

# `python3 -V` 的自报版本（"Python 3.14.7" → "3.14.7"；取不到 ⇒ 空）
py_pin_version_of() {
  [ -n "${1:-}" ] && [ -x "$1" ] || return 0
  "$1" -V 2>&1 | head -n 1 | sed 's/^[^0-9]*//'
}

# 版本闸门：自报版本必须**等于** pin 版本
py_matches_pin() {
  [ "$(py_pin_version_of "${1:-}")" = "$PY_PIN_VERSION" ]
}

# `install.json` 是**跨仓契约**（牧羊人写、牧笛读）。字段：
#   runtime / target / python{version,path,entry} / uv{version,path} / uv_cache / bundle{sha256}
# 只用 awk 取键 —— 安装器不引入 python 依赖（此刻未必有可用解释器）。
json_block_field() {  # <file> <block> <key> → 值（缺失 ⇒ 空）
  local _f="$1" _b="$2" _k="$3"
  [ -f "$_f" ] || return 0
  awk -v b="$_b" -v k="$_k" '
    inb == 0 { if (index($0, "\"" b "\"") > 0 && index($0, "{") > 0) inb = 1; next }
    inb == 1 {
      if (index($0, "}") > 0) { inb = 2; next }
      if (index($0, "\"" k "\"") > 0) {
        v = $0
        sub(/^[^:]*:[[:space:]]*"/, "", v)
        sub(/".*$/, "", v)
        print v
        exit
      }
    }
  ' "$_f"
}

json_top_field() {  # <file> <key> → 顶层字符串值（缺失 ⇒ 空）
  local _f="$1" _k="$2"
  [ -f "$_f" ] || return 0
  awk -v k="$_k" '
    index($0, "\"" k "\"") > 0 && $0 ~ /:[[:space:]]*"/ {
      v = $0
      sub(/^[[:space:]]*"[^"]*"[[:space:]]*:[[:space:]]*"/, "", v)
      sub(/".*$/, "", v)
      print v
      exit
    }
  ' "$_f"
}

# 牧羊人的安装标记能不能复用（只读，不落盘）。成功 ⇒ 0，并设 SHEPHERD_PY / SHEPHERD_UV /
# SHEPHERD_CACHE；失败 ⇒ 1，把**原因**留在 SHEPHERD_WHY（后续日志如实说明，不静默跳过）。
SHEPHERD_PY=""; SHEPHERD_UV=""; SHEPHERD_CACHE=""; SHEPHERD_WHY=""; SHEPHERD_WHY_EN=""
shepherd_probe() {
  SHEPHERD_PY=""; SHEPHERD_UV=""; SHEPHERD_CACHE=""; SHEPHERD_WHY=""; SHEPHERD_WHY_EN=""
  if [ ! -f "$SHEPHERD_INSTALL_JSON" ]; then
    SHEPHERD_WHY="$SHEPHERD_INSTALL_JSON 不存在"
    SHEPHERD_WHY_EN="$SHEPHERD_INSTALL_JSON does not exist"
    return 1
  fi
  local _rt="" _py="" _uv="" _cache="" _real=""
  _rt="$(json_top_field "$SHEPHERD_INSTALL_JSON" runtime)"
  if [ -n "$_rt" ] && [ "$_rt" != "bundled" ]; then
    SHEPHERD_WHY="install.json 的 runtime=$_rt（不是内置运行时 ⇒ 解释器版本不受 pin 约束）"
    SHEPHERD_WHY_EN="install.json runtime=$_rt (not the bundled runtime ⇒ interpreter version is not pin-constrained)"
    return 1
  fi
  _py="$(json_block_field "$SHEPHERD_INSTALL_JSON" python path)"
  if [ -z "$_py" ] || [ ! -x "$_py" ]; then
    SHEPHERD_WHY="install.json 的 python.path 不存在 / 不可执行（${_py:-空}）"
    SHEPHERD_WHY_EN="install.json python.path is missing / not executable (${_py:-empty})"
    return 1
  fi
  _real="$(py_pin_version_of "$_py")"
  if [ "$_real" != "$PY_PIN_VERSION" ]; then
    SHEPHERD_WHY="牧羊人的解释器自报 ${_real:-（取不到版本）}，本安装器要求 $PY_PIN_VERSION"
    SHEPHERD_WHY_EN="Shepherd interpreter reports ${_real:-unknown}, this installer requires $PY_PIN_VERSION"
    return 1
  fi
  _uv="$(json_block_field "$SHEPHERD_INSTALL_JSON" uv path)"
  [ -x "$_uv" ] || _uv=""
  _cache="$(json_top_field "$SHEPHERD_INSTALL_JSON" uv_cache)"
  [ -d "$_cache" ] || _cache=""
  SHEPHERD_PY="$_py"; SHEPHERD_UV="$_uv"; SHEPHERD_CACHE="$_cache"
  return 0
}

# ── 牧笛自己的内置包（bundle）──────────────────────────────────────────────
# 与牧羊人 bundle 同构：`dist/` 里是**上游原始压缩包**（sha256 与上游一致），`uv-cache/`
# 是依赖的离线解析材料。安装时解压成 `tools/` 下的 store（目录名取自 pin 的 entry）。
FLUTE_BUNDLE_PINNED=""; FLUTE_BUNDLE_SHA=""; FLUTE_BUNDLE_WANTED=""

flute_bundle_pin() {  # → 发布摘要（显式变量 > scripts/bundle/bundle.sha256 > 空）
  local _p=""
  if [ -n "${FLUTE_BUNDLE_PIN_SHA256:-}" ]; then printf '%s' "$FLUTE_BUNDLE_PIN_SHA256"; return 0; fi
  for _p in "${FLUTE_BUNDLE_PIN_FILE:-}" "$SCRIPT_DIR/bundle/bundle.sha256" "$SCRIPT_REPO/scripts/bundle/bundle.sha256"; do
    [ -n "$_p" ] && [ -f "$_p" ] || continue
    awk 'NF { print $1; exit }' "$_p"
    return 0
  done
  return 0
}

flute_bundle_remote() {  # 发布包：下载 + 摘要闸门；成功打印本地路径
  local _name="shepherd-flute-bundle-${FLUTE_BUNDLE_VERSION}-${BUNDLE_TARGET}.tar.zst"
  local _url="${FLUTE_BUNDLE_URL_BASE%/}/$_name" _want="" _got="" _dst="" _r=""
  _want="$(flute_bundle_pin)"
  if [ -z "$_want" ]; then
    printf '   ⚠️  发布地址的牧笛内置包没有 pinned 摘要 ⇒ 拒绝下载（不校验的产物不装）\n' >&2
    printf '      ➜ 离线部署：在联网机 bash scripts/bundle/build.sh --pin，把产物与 .sha256 一起带过去\n' >&2
    return 1
  fi
  if [ "${DRY_RUN:-0}" -eq 1 ]; then
    printf '   ℹ️  [dry-run] 将下载牧笛内置包（pinned 摘要）: %s\n' "$_url" >&2
    return 1
  fi
  mkdir -p "$FLUTE_HOME/tools/downloads" || return 1
  _dst="$FLUTE_HOME/tools/downloads/$_name"
  if [ -f "$_dst" ] && [ "$(uv_sha256 "$_dst")" = "$_want" ]; then
    printf '%s\n' "$_dst"
    return 0
  fi
  printf '   ⏳ 下载牧笛内置包（%s）… ' "$_url" >&2
  if ! curl -LsSf "$_url" -o "$_dst.part" 2>>"$LOG"; then
    rm -f "$_dst.part"
    printf '✗\n' >&2
    printf '   ➜ 下载失败：离线 / 内网环境请用 FLUTE_BUNDLE=<本地文件> 显式给出\n' >&2
    return 1
  fi
  _got="$(uv_sha256 "$_dst.part")"
  if [ "$_got" != "$_want" ]; then
    rm -f "$_dst.part"
    printf '✗\n' >&2
    printf '   ⛔ 牧笛内置包摘要不符：实得 %s，pin 期望 %s\n' "${_got:-空}" "$_want" >&2
    return 1
  fi
  mv -f "$_dst.part" "$_dst"
  printf '✅\n' >&2
  printf '%s\n' "$_dst"
}

flute_bundle_candidate() {  # → 打印内置包路径（显式 > 安装器旁 dist/ > 检出 dist/ > 发布地址）
  local _c="" _d=""
  if [ -n "${FLUTE_BUNDLE:-}" ]; then
    if [ -f "$FLUTE_BUNDLE" ]; then
      printf '%s\n' "$FLUTE_BUNDLE"
    else
      printf '⛔ FLUTE_BUNDLE 指向的文件不存在：%s\n' "$FLUTE_BUNDLE" >&2
    fi
    return 0
  fi
  for _d in "$SCRIPT_DIR/dist" "$SCRIPT_DIR/../dist" "$SCRIPT_REPO/dist"; do
    [ -n "$_d" ] && [ -d "$_d" ] || continue
    _c="$(ls -1t "$_d"/shepherd-flute-bundle-*"-$BUNDLE_TARGET".tar.zst 2>/dev/null | head -n 1)"
    if [ -n "$_c" ]; then printf '%s\n' "$_c"; return 0; fi
  done
  # ④ 发布地址（与内核同构：必须有 pinned 摘要才下载）
  _c="$(flute_bundle_remote)" && { printf '%s\n' "$_c"; return 0; }
  return 0
}

# 解压内置包的组件到 `$FLUTE_HOME/tools`（幂等：已落地的 store 不重建）
#   <bundle> [python|tools]
#     python（默认） = Python store + uv + 离线 cache
#     tools          = 只要 uv + 离线 cache（**复用牧羊人解释器**时用：解释器是借的，
#                      uv 与离线依赖材料仍取牧笛自己的 —— 否则离线装 websockets 会漂到
#                      牧羊人那份 cache 的版本上）
flute_bundle_install() {  # <bundle> [python|tools]
  local _b="$1" _mode="${2:-python}" _tmp="" _want="" _got="" _pyart="" _uvart="" _u="" _pv=""
  _want="$(flute_bundle_pin)"
  _got="$(uv_sha256 "$_b")"
  if [ -z "$_got" ]; then
    printf '⛔ 校验失败：本机既无 sha256sum 也无 shasum，无法校验内置包完整性\n' >&2
    return 1
  fi
  if [ -n "$_want" ] && [ "$_got" != "$_want" ]; then
    printf '⛔ 内置包摘要不符：%s 实得 %s，pin 期望 %s —— 产物被截断或篡改，拒绝解压\n' \
      "$(basename -- "$_b")" "$_got" "$_want" >&2
    return 1
  fi
  # 幂等：要的东西都已在位 ⇒ 不重新解压
  if [ -x "$FLUTE_HOME/tools/$UV_ENTRY/uv" ] && [ -d "$FLUTE_HOME/tools/uv-cache" ]; then
    if [ "$_mode" = "tools" ] || { [ -x "$FLUTE_HOME/tools/$PY_ENTRY/bin/python3" ] \
        && py_matches_pin "$FLUTE_HOME/tools/$PY_ENTRY/bin/python3"; }; then
      printf '   ℹ️  内置运行时已在位（不重新解压）: %s\n' "$FLUTE_HOME/tools"
      return 0
    fi
  fi
  [ -n "$_want" ] || printf '   ⚠️  内置包无发布 pin（bundle.sha256 为空）⇒ 仅做产物级 sha256 校验\n'
  if ! command -v zstd >/dev/null 2>&1; then
    printf '⛔ 解压内置包需要 zstd（Ubuntu/Debian: apt-get install zstd；macOS: brew install zstd）\n' >&2
    return 1
  fi
  _tmp="$(mktemp -d 2>/dev/null || printf '%s/flute-bundle.%s' "${TMPDIR:-/tmp}" "$$")"
  mkdir -p "$_tmp"
  if ! ( cd "$_tmp" && zstd -dc -- "$_b" | tar -xf - ); then
    rm -rf "$_tmp"
    printf '⛔ 解压失败：归档损坏（此时才允许说「包坏了」）—— %s\n' "$(basename -- "$_b")" >&2
    return 1
  fi
  _uvart="$(ls -1 "$_tmp"/dist/uv-*.tar.gz 2>/dev/null | head -n 1)"
  if [ -z "$_uvart" ]; then
    rm -rf "$_tmp"
    printf '⛔ 内置包不完整：dist/ 里缺 uv 的原始产物\n' >&2
    return 1
  fi
  if [ "$_mode" = "python" ]; then
    _pyart="$(ls -1 "$_tmp"/dist/cpython-*.tar.gz 2>/dev/null | head -n 1)"
    if [ -z "$_pyart" ]; then
      rm -rf "$_tmp"
      printf '⛔ 内置包不完整：dist/ 里缺 Python 的原始产物\n' >&2
      return 1
    fi
    if [ "$(uv_sha256 "$_pyart")" != "$PY_PIN_SHA256" ]; then
      rm -rf "$_tmp"
      printf '⛔ 产物摘要不符：Python 压缩包与 pin 不一致（期望 %s）—— 产物与本安装器 pin 不匹配\n' "$PY_PIN_SHA256" >&2
      return 1
    fi
  fi
  _u=""
  local _t=""
  _t="$(uv_bootstrap_target 2>/dev/null || true)"
  if [ -n "$_t" ]; then uv_pin_for_target "$_t" >/dev/null 2>&1 && _u="$UV_PIN_SHA256"; fi
  if [ -n "$_u" ] && [ "$(uv_sha256 "$_uvart")" != "$_u" ]; then
    rm -rf "$_tmp"
    printf '⛔ 产物摘要不符：uv 压缩包与 pin 不一致（期望 %s）\n' "$_u" >&2
    return 1
  fi
  mkdir -p "$FLUTE_HOME/tools"
  rm -rf "$FLUTE_HOME/tools/$UV_ENTRY.new"
  mkdir -p "$FLUTE_HOME/tools/$UV_ENTRY.new"
  if ! tar -xzf "$_uvart" -C "$FLUTE_HOME/tools/$UV_ENTRY.new" --strip-components=1; then
    rm -rf "$_tmp" "$FLUTE_HOME/tools/$UV_ENTRY.new"
    printf '⛔ 解压失败：uv 归档损坏\n' >&2
    return 1
  fi
  rm -rf "$FLUTE_HOME/tools/$UV_ENTRY"
  mv "$FLUTE_HOME/tools/$UV_ENTRY.new" "$FLUTE_HOME/tools/$UV_ENTRY"
  # 离线依赖材料原样落地（没有它 `uv pip install --offline` 仍会想联网）
  if [ -d "$_tmp/uv-cache" ]; then
    rm -rf "$FLUTE_HOME/tools/uv-cache.new"
    cp -a "$_tmp/uv-cache" "$FLUTE_HOME/tools/uv-cache.new"
    rm -rf "$FLUTE_HOME/tools/uv-cache"
    mv "$FLUTE_HOME/tools/uv-cache.new" "$FLUTE_HOME/tools/uv-cache"
  fi
  if [ "$_mode" = "python" ]; then
    rm -rf "$FLUTE_HOME/tools/$PY_ENTRY.new"
    mkdir -p "$FLUTE_HOME/tools/$PY_ENTRY.new"
    if ! tar -xzf "$_pyart" -C "$FLUTE_HOME/tools/$PY_ENTRY.new" --strip-components=1; then
      rm -rf "$_tmp" "$FLUTE_HOME/tools/$PY_ENTRY.new"
      printf '⛔ 解压失败：Python 归档损坏\n' >&2
      return 1
    fi
    rm -rf "$FLUTE_HOME/tools/$PY_ENTRY"
    mv "$FLUTE_HOME/tools/$PY_ENTRY.new" "$FLUTE_HOME/tools/$PY_ENTRY"
  fi
  rm -rf "$_tmp"
  if [ "$_mode" = "python" ]; then
    _pv="$(py_pin_version_of "$FLUTE_HOME/tools/$PY_ENTRY/bin/python3")"
    if [ "$_pv" != "$PY_PIN_VERSION" ]; then
      printf '⛔ 内置解释器自证不符：自报「%s」，pin 要求 Python %s\n' "${_pv:-取不到版本}" "$PY_PIN_VERSION" >&2
      return 1
    fi
    printf '   ✅ 内置运行时已落地：Python %s → %s · uv → %s\n' \
      "$_pv" "$FLUTE_HOME/tools/$PY_ENTRY" "$FLUTE_HOME/tools/$UV_ENTRY"
  else
    printf '   ✅ 内置 uv 与离线 cache 已落地：%s（解释器仍用牧羊人的）\n' "$FLUTE_HOME/tools"
  fi
  return 0
}

# 解析解释器来源（**只读**，不落盘）。成功 ⇒ 0 并设 FLUTE_PY_SOURCE / FLUTE_PY_PATH；
# 未命中任何来源 ⇒ 1（调用方回落自取路径）；显式指定但不可用 ⇒ 2（错误已打印，必须失败）。
FLUTE_PY_SOURCE=""; FLUTE_PY_PATH=""; FLUTE_UV_HINT=""; FLUTE_CACHE_HINT=""
resolve_interpreter() {
  FLUTE_PY_SOURCE=""; FLUTE_PY_PATH=""; FLUTE_UV_HINT=""; FLUTE_CACHE_HINT=""; FLUTE_BUNDLE_WANTED=""
  local _v="" _b=""
  # ① FLUTE_PYTHON：用户说了算，但版本必须对；不对就硬报错（不悄悄换别人）
  if [ -n "${FLUTE_PYTHON:-}" ]; then
    if [ ! -x "${FLUTE_PYTHON:-}" ]; then
      printf '⛔ FLUTE_PYTHON 指向的解释器不存在 / 不可执行：%s\n' "$FLUTE_PYTHON" >&2
      printf '   显式指定必须可用 —— 改指向 3.14.7 的解释器，或去掉 FLUTE_PYTHON 让安装器自行发现。\n' >&2
      return 2
    fi
    _v="$(py_pin_version_of "$FLUTE_PYTHON")"
    if [ "$_v" != "$PY_PIN_VERSION" ]; then
      printf '⛔ FLUTE_PYTHON 版本不符：%s 自报「%s」，本安装器要求 Python %s\n' \
        "$FLUTE_PYTHON" "${_v:-取不到版本}" "$PY_PIN_VERSION" >&2
      printf '   版本必须与安装器的 pin 一致（否则装出来的实例与声明不符）；\n' >&2
      printf '   改指向 3.14.7 的解释器，或去掉 FLUTE_PYTHON 让安装器自行发现（牧羊人 → 内置包 → 自取）。\n' >&2
      return 2
    fi
    FLUTE_PY_SOURCE="env"; FLUTE_PY_PATH="$FLUTE_PYTHON"
    printf '   ℹ️  解释器来源：FLUTE_PYTHON 显式指定（Python %s）→ %s\n' "$_v" "$FLUTE_PY_PATH"
    return 0
  fi
  # ② 发现牧羊人（只借解释器；它的 venv / 依赖 / 数据一概不碰）
  if shepherd_probe; then
    FLUTE_PY_SOURCE="shepherd"; FLUTE_PY_PATH="$SHEPHERD_PY"
    FLUTE_UV_HINT="$SHEPHERD_UV"; FLUTE_CACHE_HINT="$SHEPHERD_CACHE"
    printf '   ✅ 复用牧羊人解释器 %s（%s）\n' "$PY_PIN_VERSION" "$FLUTE_PY_PATH"
    printf '      只借解释器：venv / websockets / data 全部由牧笛自己在 %s 下创建\n' "$FLUTE_HOME"
    return 0
  fi
  if lang_is_en; then
    printf '   ℹ️  No reusable Shepherd found: %s\n' "${SHEPHERD_WHY_EN:-unknown reason}"
  else
    printf '   ℹ️  未发现可复用的牧羊人：%s\n' "${SHEPHERD_WHY:-未知原因}"
  fi
  # ③ 自己的内置包（已落地的 tools/ 优先，其次 bundle 文件）
  if [ -x "$FLUTE_HOME/tools/$PY_ENTRY/bin/python3" ] && py_matches_pin "$FLUTE_HOME/tools/$PY_ENTRY/bin/python3"; then
    FLUTE_PY_SOURCE="own-tools"; FLUTE_PY_PATH="$FLUTE_HOME/tools/$PY_ENTRY/bin/python3"
    FLUTE_UV_HINT="$FLUTE_HOME/tools/$UV_ENTRY/uv"; FLUTE_CACHE_HINT="$FLUTE_HOME/tools/uv-cache"
    printf '   ℹ️  解释器来源：牧笛自有 tools/（%s）\n' "$FLUTE_PY_PATH"
    return 0
  fi
  _b="$(flute_bundle_candidate)"
  if [ -n "$_b" ]; then
    FLUTE_PY_SOURCE="bundle"; FLUTE_BUNDLE_WANTED="$_b"
    FLUTE_PY_PATH="$FLUTE_HOME/tools/$PY_ENTRY/bin/python3"
    FLUTE_UV_HINT="$FLUTE_HOME/tools/$UV_ENTRY/uv"; FLUTE_CACHE_HINT="$FLUTE_HOME/tools/uv-cache"
    printf '   ℹ️  解释器来源：牧笛内置包 %s（解压 → %s）\n' "$_b" "$FLUTE_HOME/tools/$PY_ENTRY"
    return 0
  fi
  # ④ 全未命中 ⇒ 回落（需要网络）
  printf '   ⚠️  无牧羊人、无内置包 ⇒ 回落到「自取 uv + uv python install %s」（需要网络）\n' "$PY_PIN"
  return 1
}

# 可复用的 uv cache（牧羊人的优先，其次自己的）—— 顺序即「先借后己」
uv_cache_candidates() {
  local _c=""
  for _c in "${SHEPHERD_CACHE:-}" "${FLUTE_CACHE_HINT:-}" "$FLUTE_HOME/tools/uv-cache"; do
    [ -n "$_c" ] && [ -d "$_c" ] || continue
    printf '%s\n' "$_c"
  done | awk '!seen[$0]++'
}

# help = 脚本头部那段连续注释（`#` 开头），从第 2 行到第一行非注释为止。
usage() {
  if lang_is_en; then
    usage_en
    return 0
  fi
  awk 'NR>1 && /^#/ { sub(/^# ?/, ""); print; next } NR>1 { exit }' "$0"
}

usage_en() {
  cat <<'EOF'
install.sh — Flute Post one-command installer (six stages)

  bash scripts/install.sh
  bash scripts/install.sh --host 0.0.0.0
  bash scripts/install.sh --dir D --port N --no-enable
  bash scripts/install.sh doctor
  bash scripts/install.sh --uninstall [--purge] [--yes]

Options
  --dir DIR         checkout directory (default $FLUTE_HOME/app)
  --data-dir DIR    data directory (default $FLUTE_HOME/data)
  --host HOST       bind address (default 127.0.0.1)
  --port N          HTTP port (default 8765)
  --ws-port N       WS port (default HTTP port + 1)
  --unit-name NAME  user systemd unit name (default shepherd-flute)
  --unit-dir DIR    unit directory (default $HOME/.config/systemd/user)
  --repo-url URL    repository source (default $FLUTE_REPO_URL)
  --no-enable       write the unit but do not start it
  --dry-run         show the plan without writing
  --uninstall       stop the service and remove the unit (keep data)
  --purge           with --uninstall: also remove the data directory
  --force           overwrite an existing unit with different content
  --yes             answer confirmation prompts with yes
  --lang zh|en      installer language (default en; or FLUTE_INSTALL_LANG)
  -h, --help        show this help

Environment
  FLUTE_HOME, FLUTE_DATA_DIR, FLUTE_REPO_URL, FLUTE_PYTHON,
  FLUTE_BUNDLE, FLUTE_INSTALL_LANG, FLUTE_INSTALL_VERBOSE

Doctor checks
  checkout, interpreter, runtime dependency, data directory, admin token,
  service unit, service state, port, API probe.
  Exit 0 when there is no FAIL; exit 1 when any FAIL is present.
EOF
}

# ── 安装语言 · Installer language ────────────────────────────────────
lang_is_en() { [ "${INSTALL_LANG:-en}" = "en" ]; }

# 默认英文（未显式选择语言时英文优先）。中文由 --lang zh /
# FLUTE_INSTALL_LANG=zh 显式选择；交互安装另有首问。
lang_default() { INSTALL_LANG="en"; }

lang_validate() {
  case "${INSTALL_LANG:-}" in
    '')
      if [ "${INSTALL_LANG_EXPLICIT:-0}" -eq 1 ]; then
        printf 'Invalid --lang value: (empty) (expected zh or en)\n' >&2
        exit 2
      fi
      return 0
      ;;
    zh|en) return 0 ;;
    *) printf 'Invalid --lang value: %s (expected zh or en)\n' "$INSTALL_LANG" >&2; exit 2 ;;
  esac
}

# 语言选择只发生在**普通安装**且确有终端时；doctor / uninstall / 非交互路径
# 保持“不提问、不挂起”。显式 --lang / FLUTE_INSTALL_LANG 永远优先。
lang_select() {
  [ "$INSTALL_LANG_EXPLICIT" -eq 1 ] && return 0
  if [ "$DOCTOR" -eq 0 ] && [ "$UNINSTALL" -eq 0 ] && [ -r /dev/tty ]; then
    local _reply=""
    printf '\n🌐 Language / 语言: 1) 中文  2) English [2]: ' >&2
    IFS= read -r _reply </dev/tty || _reply=""
    case "$_reply" in
      1|zh|ZH|中文)             INSTALL_LANG="zh" ;;
      2|en|EN|English|english|"") INSTALL_LANG="en" ;;
      *)                        INSTALL_LANG="en" ;;
    esac
    [ -z "$INSTALL_LANG" ] && lang_default
    return 0
  fi
  lang_default
}

say() {  # say <中文> <English>
  if lang_is_en; then printf '%s\n' "$2"; else printf '%s\n' "$1"; fi
}

sayf() {  # sayf <中文格式> <English格式> [参数...]
  local _zh="$1" _en="$2"; shift 2
  if lang_is_en; then printf "$_en" "$@"; else printf "$_zh" "$@"; fi
}

# 参数解析之前先取显式语言，保证 `--help --lang en` 与错误提示也走对语言。
for ((_i = 1; _i <= $#; _i++)); do
  _arg="${!_i}"
  if [ "$_arg" = "--lang" ]; then
    _j=$((_i + 1))
    [ "$_j" -le $# ] && INSTALL_LANG="${!_j}" && INSTALL_LANG_EXPLICIT=1
  else
    case "$_arg" in
      --lang=*) INSTALL_LANG="${_arg#--lang=}"; INSTALL_LANG_EXPLICIT=1 ;;
    esac
  fi
done
lang_validate
[ -z "$INSTALL_LANG" ] && lang_default

while [ $# -gt 0 ]; do
  case "$1" in
    doctor)        DOCTOR=1; shift ;;
    --dir)         APP_DIR="${2:-}"; shift 2 ;;
    --data-dir)    DATA_DIR="${2:-}"; shift 2 ;;
    --host)        HOST="${2:-}"; shift 2 ;;
    --port)        PORT="${2:-}"; shift 2 ;;
    --ws-port)     WS_PORT="${2:-}"; shift 2 ;;
    --unit-name)   UNIT_NAME="${2:-}"; shift 2 ;;
    --unit-dir)    UNIT_DIR="${2:-}"; UNIT_DIR_GIVEN=1; shift 2 ;;
    --repo-url)    REPO_URL="${2:-}"; shift 2 ;;
    --no-enable)   ENABLE=0; shift ;;
    --dry-run)     DRY_RUN=1; shift ;;
    --uninstall)   UNINSTALL=1; shift ;;
    --purge)       PURGE=1; shift ;;
    --force)       FORCE=1; shift ;;
    --yes)         ASSUME_YES=1; shift ;;
    --lang)        [ $# -ge 2 ] || { printf 'Invalid --lang value: (missing) (expected zh or en)\n' >&2; exit 2; }; INSTALL_LANG="$2"; INSTALL_LANG_EXPLICIT=1; shift 2 ;;
    --lang=*)      INSTALL_LANG="${1#--lang=}"; INSTALL_LANG_EXPLICIT=1; shift ;;
    -h|--help)     lang_validate; usage; exit 0 ;;
    *)             printf '未知参数: %s（-h 看用法）\n' "$1" >&2; exit 2 ;;
  esac
done
lang_validate

# ── 路径归一 ──────────────────────────────────────────────────────────
abspath() {  # 相对路径按 $PWD 归一（系统单元里的路径必须是绝对的）
  case "$1" in
    /*) printf '%s\n' "$1" ;;
    *)  printf '%s/%s\n' "$(pwd -P)" "$1" ;;
  esac
}

HOME="${HOME:-$(cd ~ && pwd)}"
FLUTE_HOME="${FLUTE_HOME:-$HOME/.shepherd-flute}"
[ -n "$APP_DIR" ]  || APP_DIR="$FLUTE_HOME/app"
[ -n "$DATA_DIR" ] || DATA_DIR="${FLUTE_DATA_DIR:-$FLUTE_HOME/data}"
[ -n "$UNIT_DIR" ] || UNIT_DIR="$HOME/.config/systemd/user"
APP_DIR="$(abspath "$APP_DIR")"
DATA_DIR="$(abspath "$DATA_DIR")"
UNIT_DIR="$(abspath "$UNIT_DIR")"
UNIT_FILE="$UNIT_DIR/$UNIT_NAME.service"
LOG="$FLUTE_HOME/logs/install.log"
export FLUTE_HOME

# 牧羊人的产地根（发现它的**唯一**入口：只读它的 install.json，不读别的）
SHEPHERD_HOME="${SHEPHERD_HOME:-$HOME/.shepherd}"
SHEPHERD_INSTALL_JSON="$SHEPHERD_HOME/install.json"

# ── 用法 / 环境错误（**在任何落盘之前** exit 2）────────────────────────
case "$PORT" in
  ''|*[!0-9]*) printf '⛔ --port 必须是数字（得到 "%s"）\n' "$PORT" >&2; exit 2 ;;
esac
if [ -n "$WS_PORT" ]; then
  case "$WS_PORT" in
    ''|*[!0-9]*) printf '⛔ --ws-port 必须是数字（得到 "%s"）\n' "$WS_PORT" >&2; exit 2 ;;
  esac
else
  WS_PORT=$((PORT + 1))
fi
if [ "$PORT" -lt 1 ] || [ "$PORT" -gt 65535 ]; then
  printf '⛔ --port 超出端口范围（1-65535）: %s\n' "$PORT" >&2; exit 2
fi
if [ "$WS_PORT" -lt 1 ] || [ "$WS_PORT" -gt 65535 ]; then
  printf '⛔ --ws-port 超出端口范围（1-65535）: %s\n' "$WS_PORT" >&2; exit 2
fi
if [ "$PORT" = "$WS_PORT" ]; then
  printf '⛔ --port 与 --ws-port 不能相同（%s）—— HTTP 与 WS 是两个监听口\n' "$PORT" >&2; exit 2
fi
if [ -z "$HOST" ]; then printf '⛔ --host 不能为空\n' >&2; exit 2; fi
case "$UNIT_NAME" in
  ''|*/*) printf '⛔ --unit-name 必须是非空、不含 "/" 的单元名（得到 "%s"）\n' "$UNIT_NAME" >&2; exit 2 ;;
esac
if [ "$PURGE" -eq 1 ] && [ "$UNINSTALL" -eq 0 ]; then
  printf '⛔ --purge 只能与 --uninstall 同用（它决定「数据留不留」，不是独立动作）\n' >&2
  printf '   用法错误（exit 2）。\n' >&2
  exit 2
fi
if [ "$UNINSTALL" -eq 1 ] && [ "$DRY_RUN" -eq 1 ]; then
  printf '⛔ --uninstall 与 --dry-run 不能同用（卸载要么真做、要么别调）\n' >&2
  printf '   用法错误（exit 2）。\n' >&2
  exit 2
fi

# ── 输出与日志 ────────────────────────────────────────────────────────
step() { printf '\n▶ %s\n' "$1"; }

# --dry-run：只印计划，不改系统（阶段 1 前提检查仍真跑 —— 它本来就只读）。
# 判据：dry-run 跑完，FLUTE_HOME / UNIT_DIR 里不新增任何东西。
dry_skip() {  # dry_skip <中文计划> <English plan>
  if lang_is_en; then
    printf '   ℹ️  [dry-run] Will %s\n' "$2"
  else
    printf '   ℹ️  [dry-run] 将 %s\n' "$1"
  fi
}

# 日志**惰性创建**：dry-run 一个字节都不落（LOG 只在第一次 run 时存在）。
LOG_READY=0
log_init() {
  [ "$LOG_READY" -eq 1 ] && return 0
  mkdir -p "$(dirname -- "$LOG")" 2>/dev/null || true
  LOG_READY=1
}

# run <标签> <命令...>：折叠模式只回一行状态（CI 友好）；VERBOSE=1 时逐字流式。
run() {
  local label="$1"; shift
  local rc
  if [ "$VERBOSE" = "1" ]; then
    printf '   → %s\n' "$label"
    "$@" 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  else
    log_init
    printf '   ⏳ %s … ' "$label"
    "$@" >>"$LOG" 2>&1; rc=$?
    if [ "$rc" -eq 0 ]; then printf '✅\n'; else printf '❌ (rc=%s，详见 %s)\n' "$rc" "$LOG"; fi
  fi
  return "$rc"
}

# 网络类重试（**只**用于 clone / 下载）；配置类错误绝不走这里。
retry() {
  local n="$1"; shift
  local i=1
  while :; do
    "$@" && return 0
    [ "$i" -ge "$n" ] && return 1
    i=$((i + 1))
    sleep 2
  done
}

# run_in_dir <目录> <标签> <命令...>：用位置参数传目录（不拼字符串）⇒ 含空格也不散架。
run_in_dir() {
  local _dir="$1" _label="$2"; shift 2
  run "$_label" bash -c 'cd "$1" || exit 1; shift; exec "$@"' _ "$_dir" "$@"
}

# 日志脱敏：凭据形态的值一律抹掉（只保留键名/结构）。日志尾部整体过一遍。
redact_log() {
  [ -f "$LOG" ] || return 0
  sed -i -E \
    -e 's/([A-Za-z0-9_]{0,32}(TOKEN|SECRET|PASSWORD|API_KEY|APP_ID)[A-Za-z0-9_]{0,32}[[:space:]]*=[[:space:]]*)[^[:space:]]+/\1***/Ig' \
    -e 's#(https?://)[^/@[:space:]]+:[^/@[:space:]]*@#\1***:***@#g' \
    "$LOG" 2>/dev/null || true
}

# ── 提问通道（唯一入口；tty 判据 = [ -t 0 ]）───────────────────────────
fd3_open() { (: <&3) 2>/dev/null; }
has_tty() { [ -t 0 ]; }

# 接上一条可读的输入流：调用方显式给的 fd 3 优先（可测试的缝），其次真终端。
# 接不上 ⇒ 非交互（调用方**不提问、不失败、不挂起**）。
attach_input() {
  fd3_open && return 0
  if has_tty || (: </dev/tty) 2>/dev/null; then
    exec 3</dev/tty
    return 0
  fi
  return 1
}

# ask <提示> <默认> —— 从 fd 3 读一行；空行 ⇒ 默认值（回车即用）
ask() {
  local prompt="$1" default="${2:-}" reply=""
  if [ -n "$default" ]; then
    printf '%s [%s]: ' "$prompt" "$default" >&2
  else
    printf '%s: ' "$prompt" >&2
  fi
  IFS= read -r -u 3 reply || reply=""
  printf '%s' "${reply:-$default}"
}

# confirm <提示> <默认Y/N> → 0 = 是
confirm() {
  local reply
  reply="$(ask "$1" "$2")"
  case "$(printf '%s' "$reply" | tr '[:upper:]' '[:lower:]')" in
    y|yes|是) return 0 ;;
  esac
  return 1
}

# ── 运行态探针 ────────────────────────────────────────────────────────
tcp_probe() {  # <host> <port> → 0 = 可连
  local h="$1" p="$2"
  if command -v timeout >/dev/null 2>&1; then
    timeout 3 bash -c "exec 3<>/dev/tcp/$h/$p" >/dev/null 2>&1
  else
    bash -c "exec 3<>/dev/tcp/$h/$p" >/dev/null 2>&1
  fi
}

# 探活用的回环地址：绑 0.0.0.0 / :: 时连不上这两个字面量，须换回 127.0.0.1
probe_host() {  # <bind-host>
  case "$1" in
    0.0.0.0|"::"|"*"|"") printf '127.0.0.1\n' ;;
    *) printf '%s\n' "$1" ;;
  esac
}

# API 探活：GET /api/v1/protocol（公开只读口，无需令牌）→ 期望 200
api_probe() {  # <host> <port>
  local url="http://$1:$2/api/v1/protocol" code=""
  if command -v curl >/dev/null 2>&1; then
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 4 "$url" 2>/dev/null || true)"
  elif [ -x "${VENV_PY:-}" ]; then
    code="$("$VENV_PY" -c '
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=4) as r:
        print(r.status)
except Exception:
    pass
' "$url" 2>/dev/null || true)"
  fi
  [ "$code" = "200" ]
}

systemctl_available() {
  command -v systemctl >/dev/null 2>&1 || return 1
  systemctl --user show-environment >/dev/null 2>&1 || return 1
  return 0
}

unit_is_active() {
  systemctl_available || return 1
  systemctl --user is-active --quiet "$UNIT_NAME.service" 2>/dev/null
}

# ── HOME 守卫（落盘前）─────────────────────────────────────────────────
# 背景见脚本头「HOME 守卫」。要点：判据按 **passwd** 取登录 home（**不读** `$HOME`），
# 只在「未显式 --unit-dir」且「默认落点 != 登录 home 下的单元目录」时告警；
# 退出码语义**不变**（告警不改变 rc，也不擅自把默认落点改成登录 home）。
login_home() {  # → 登录 home（取不到 ⇒ 空串）
  local _u="" _h=""
  _u="$(id -un 2>/dev/null || true)"
  [ -n "$_u" ] || return 0
  if command -v getent >/dev/null 2>&1; then
    _h="$(getent passwd "$_u" 2>/dev/null | cut -d: -f6)"
  fi
  if [ -z "$_h" ]; then
    # `~user` 展开走 passwd（与 $HOME 无关）；取不到就维持空串（调用方不猜）
    _h="$(cd -- ~"$_u" 2>/dev/null && pwd -P)"
  fi
  printf '%s\n' "$_h"
}

warn_unit_dir_home_mismatch() {
  [ "$UNIT_DIR_GIVEN" -eq 1 ] && return 0     # 显式给了落点 ⇒ 尊重其选择，不唠叨
  local _lh="" _expect=""
  _lh="$(login_home)"
  [ -n "$_lh" ] || return 0                   # 判不出登录 home ⇒ 不猜、不告警
  _expect="$_lh/.config/systemd/user"
  [ "$UNIT_DIR" = "$_expect" ] && return 0    # 一致 ⇒ 无事
  {
    printf '⚠️  $HOME 与登录 home 不一致：systemd 用户管理器只搜「登录 home」下的单元目录\n'
    printf '     $HOME     = %s\n' "$HOME"
    printf '     登录 home = %s\n' "$_lh"
    printf '     单元将落到 = %s\n' "$UNIT_FILE"
    printf '     ⇒ systemd 搜不到该目录 ⇒ systemctl --user enable --now 会在最后阶段失败（rc=1）\n'
    printf '     修正（默认语义不变，显式指定落点）：\n'
    printf '       bash %q --unit-dir %q …\n' "$SCRIPT_DIR/install.sh" "$_expect"
    systemctl_available || printf '     （本机亦无用户级 systemd ⇒ 服务不会常驻，其余可用）\n'
  } >&2
}

# ── 单元渲染（单一处；安装与 doctor 同源）──────────────────────────────
VENV_PY="$APP_DIR/.venv/bin/python"

render_unit() {
  local exec_args="--host $HOST --port $PORT"
  [ -n "$WS_PORT" ] && exec_args="$exec_args --ws-port $WS_PORT"
  cat <<EOF
[Unit]
Description=牧笛 Flute Post — 跨 Agent 通信服务（A2A 消息总线）
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=$VENV_PY $APP_DIR/server.py $exec_args
WorkingDirectory=$APP_DIR
Environment="FLUTE_DATA_DIR=$DATA_DIR"
Restart=always
RestartSec=3
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=default.target
EOF
}

# ══════════════════════════════════════════════════════════════════════════
# doctor · 自检（只读 · 不自动修）
# ══════════════════════════════════════════════════════════════════════════
# 为什么是安装器的子命令：服务端起不来时它**必须还能跑** —— 不依赖服务进程、
# 不 import 服务端代码，只要 bash + 现成检出。
# 输出契约：一行一检查 `[OK]/[WARN]/[FAIL] <检查项> — <结论>`；非 OK 附**一条**修复
# 命令（不自动修）。退出码：无 FAIL ⇒ 0；有 FAIL ⇒ 1。
# 只读：不改任何文件、不落任何值（令牌只报「在不在 / 权限对不对」，**绝不打印内容**）。
DOCTOR_FAILS=0
DOCTOR_WARNS=0
#: 运行态检查是否**实际执行**（1=执行；0=本轮明确不跑）。
#: 安装期 `--no-enable`（只落单元、不启动）与「无用户级 systemd」都置 0；`doctor` 自检恒 1。
#: 用途：令牌这种「服务端首启才生成」的**派生现象**，只有运行态检查真跑了、且本单元确实
#: active 时缺席才算 FAIL —— 否则同一段输出会自相矛盾（[skip] 运行态检查 + [FAIL] 服务在跑却缺令牌）。
DOCTOR_LIVE=1

doctor_ok() {
  local zh_label="$1" zh_detail="$2" en_label="${3:-}" en_detail="${4:-}"
  if [ "${INSTALL_LANG:-en}" = "en" ]; then
    printf '[OK]   %s — %s\n' "${en_label:-$zh_label}" "${en_detail:-$zh_detail}"
  else
    printf '[OK]   %s — %s\n' "$zh_label" "$zh_detail"
  fi
}
doctor_warn() {
  DOCTOR_WARNS=$((DOCTOR_WARNS + 1))
  local zh_label="$1" zh_detail="$2" fix="${3:-}" en_label="${4:-}" en_detail="${5:-}"
  if [ "${INSTALL_LANG:-en}" = "en" ]; then
    printf '[WARN] %s — %s\n' "${en_label:-$zh_label}" "${en_detail:-$zh_detail}"
    [ -n "$fix" ] && printf '       Fix: %s\n' "$fix"
  else
    printf '[WARN] %s — %s\n' "$zh_label" "$zh_detail"
    [ -n "$fix" ] && printf '       修复: %s\n' "$fix"
  fi
  return 0
}
doctor_fail() {
  DOCTOR_FAILS=$((DOCTOR_FAILS + 1))
  local zh_label="$1" zh_detail="$2" fix="${3:-}" en_label="${4:-}" en_detail="${5:-}"
  if [ "${INSTALL_LANG:-en}" = "en" ]; then
    printf '[FAIL] %s — %s\n' "${en_label:-$zh_label}" "${en_detail:-$zh_detail}"
    [ -n "$fix" ] && printf '       Fix: %s\n' "$fix"
  else
    printf '[FAIL] %s — %s\n' "$zh_label" "$zh_detail"
    [ -n "$fix" ] && printf '       修复: %s\n' "$fix"
  fi
  return 0
}

check_checkout() {
  if [ -f "$APP_DIR/server.py" ] && [ -f "$APP_DIR/db.py" ]; then
    doctor_ok "检出" "$APP_DIR（server.py + db.py 在位）" \
      "checkout" "$APP_DIR (server.py + db.py present)"
  else
    doctor_fail "检出" "缺 server.py / db.py: $APP_DIR" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'" \
      "checkout" "missing server.py / db.py: $APP_DIR"
  fi
}

check_interpreter() {
  if [ ! -x "$VENV_PY" ]; then
    doctor_fail "解释器" "不可执行: $VENV_PY" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'" \
      "interpreter" "not executable: $VENV_PY"
    return 0
  fi
  local _v=""
  _v="$(py_pin_version_of "$VENV_PY")"
  if [ "$_v" = "$PY_PIN_VERSION" ]; then
    doctor_ok "解释器" "$VENV_PY（Python $_v）" \
      "interpreter" "$VENV_PY (Python $_v)"
  else
    doctor_fail "解释器" "自报「${_v:-取不到版本}」≠ pin Python $PY_PIN_VERSION（实例与声明不符）" \
      "rm -rf '$APP_DIR/.venv' 后重跑 bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'" \
      "interpreter" "reports \"${_v:-unknown}\" != pinned Python $PY_PIN_VERSION (instance does not match declaration)"
  fi
}

check_deps() {
  if [ ! -x "$VENV_PY" ]; then
    doctor_fail "运行期依赖" "解释器缺失 ⇒ 无法判断 websockets" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'" \
      "runtime deps" "interpreter missing => cannot inspect websockets"
    return 0
  fi
  local ver=""
  ver="$("$VENV_PY" -c 'import websockets; print(websockets.__version__)' 2>/dev/null || true)"
  if [ -n "$ver" ]; then
    doctor_ok "运行期依赖" "websockets $ver（WS 长连接可用）" \
      "runtime deps" "websockets $ver (WS long connection available)"
  else
    doctor_fail "运行期依赖" "解释器里 import websockets 失败 —— 服务端会降级成「只启 HTTP」" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'" \
      "runtime deps" "import websockets failed; the server will degrade to HTTP only"
  fi
}

check_data() {
  if [ ! -d "$DATA_DIR" ]; then
    doctor_fail "数据目录" "不存在: $DATA_DIR" \
      "bash '$SCRIPT_DIR/install.sh' --data-dir '$DATA_DIR'" \
      "data dir" "does not exist: $DATA_DIR"
    return 0
  fi
  if [ ! -w "$DATA_DIR" ]; then
    doctor_fail "数据目录" "不可写: $DATA_DIR" "chmod u+w '$DATA_DIR'" \
      "data dir" "not writable: $DATA_DIR"
    return 0
  fi
  if [ -f "$DATA_DIR/flute.db" ]; then
    if [ -w "$DATA_DIR/flute.db" ]; then
      doctor_ok "数据目录" "$DATA_DIR（flute.db 在位且可写）" \
        "data dir" "$DATA_DIR (flute.db present and writable)"
    else
      doctor_fail "数据目录" "flute.db 可写位缺失: $DATA_DIR/flute.db" "chmod u+w '$DATA_DIR/flute.db'" \
        "data dir" "flute.db is not writable: $DATA_DIR/flute.db"
    fi
  else
    doctor_warn "数据目录" "$DATA_DIR 可写，但尚无 flute.db（服务端首次启动时创建）" \
      "systemctl --user start $UNIT_NAME.service" \
      "data dir" "$DATA_DIR is writable, but flute.db is absent (created on first server start)"
  fi
}

check_token() {
  local f="$APP_DIR/.admin_token"
  if [ ! -f "$f" ]; then
    # 令牌由**服务端首次启动**生成 ⇒ 「没起过服务」会让它必然缺席：这是派生现象、
    # 不是独立缺陷。判据（缺一不可）：运行态检查**确实执行** 且 本单元 active，
    # 缺席才算 FAIL；本轮不跑运行态检查 ⇒ skip，「还没起过」⇒ WARN，都不报 FAIL。
    if [ "$DOCTOR_LIVE" -eq 0 ]; then
      if [ "${INSTALL_LANG:-en}" = "en" ]; then
        printf '[skip] admin token — missing %s (service not started this run: --no-enable; generated on first server start)\n' "$f"
      else
        printf '[skip] 管理令牌 — 缺 %s（本轮未启动服务：--no-enable ⇒ 服务端首启时生成）\n' "$f"
      fi
    elif unit_is_active; then
      doctor_fail "管理令牌" "服务在跑却缺 $f（服务端启动时该生成它）" \
        "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager" \
        "admin token" "service is running but $f is missing (the server should create it on startup)"
    else
      doctor_warn "管理令牌" "缺 $f（服务端**首次启动**时生成；本实例还没起过）" \
        "systemctl --user start $UNIT_NAME.service" \
        "admin token" "missing $f (created on the server's first start; this instance has not started yet)"
    fi
    return 0
  fi
  local mode=""
  mode="$(stat -c '%a' "$f" 2>/dev/null || stat -f '%Lp' "$f" 2>/dev/null || true)"
  if [ "$mode" = "600" ]; then
    doctor_ok "管理令牌" ".admin_token 在位，权限 0600（内容不打印）" \
      "admin token" ".admin_token present, mode 0600 (contents not printed)"
  else
    doctor_warn "管理令牌" ".admin_token 在位但权限为 ${mode:-未知}（期望 600）" "chmod 600 '$f'" \
      "admin token" ".admin_token present but mode is ${mode:-unknown} (expected 600)"
  fi
}

check_unit() {
  if [ ! -f "$UNIT_FILE" ]; then
    doctor_fail "服务单元" "缺 $UNIT_FILE" \
      "bash '$SCRIPT_DIR/install.sh' --unit-name '$UNIT_NAME' --unit-dir '$UNIT_DIR'" \
      "service unit" "missing $UNIT_FILE"
    return 0
  fi
  if command -v systemd-analyze >/dev/null 2>&1; then
    local bad=""
    bad="$(systemd-analyze verify "$UNIT_FILE" 2>&1 | grep -F "$UNIT_FILE" || true)"
    if [ -n "$bad" ]; then
      doctor_fail "服务单元" "systemd-analyze 对本单元有告警" \
        "systemd-analyze verify '$UNIT_FILE'" \
        "service unit" "systemd-analyze reported warnings for this unit"
      return 0
    fi
  fi
  doctor_ok "服务单元" "$UNIT_FILE（systemd 静态校验无本单元告警）" \
    "service unit" "$UNIT_FILE (systemd static check reports no warnings for this unit)"
}

check_service() {
  if ! systemctl_available; then
    doctor_warn "服务状态" "无用户级 systemd ⇒ 服务不会常驻（其余可用）" \
      "在有用户级 systemd 的机器上重跑安装器" \
      "service" "no user-level systemd => the service will not persist (the rest works)"
    return 0
  fi
  if unit_is_active; then
    doctor_ok "服务状态" "$UNIT_NAME.service = active" \
      "service" "$UNIT_NAME.service = active"
  else
    doctor_fail "服务状态" "$UNIT_NAME.service 未在跑" \
      "systemctl --user start $UNIT_NAME.service" \
      "service" "$UNIT_NAME.service is not running"
  fi
}

check_port() {
  local ph=""
  ph="$(probe_host "$HOST")"
  if tcp_probe "$ph" "$PORT"; then
    doctor_ok "端口连通" "$ph:$PORT（HTTP；WS 期望 $WS_PORT）" \
      "port" "$ph:$PORT (HTTP; WS expected on $WS_PORT)"
  else
    doctor_fail "端口连通" "$ph:$PORT 连不上" \
      "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager" \
      "port" "$ph:$PORT is unreachable"
  fi
}

check_api() {
  local ph=""
  ph="$(probe_host "$HOST")"
  if api_probe "$ph" "$PORT"; then
    doctor_ok "API 探活" "GET /api/v1/protocol → 200" \
      "API probe" "GET /api/v1/protocol -> 200"
  else
    doctor_fail "API 探活" "GET /api/v1/protocol 未返回 200" \
      "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager" \
      "API probe" "GET /api/v1/protocol did not return 200"
  fi
}

check_linger() {
  command -v loginctl >/dev/null 2>&1 || return 0
  local linger=""
  linger="$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)"
  if [ "$linger" = "yes" ]; then
    doctor_ok "linger" "已开（注销后用户级服务继续常驻）" \
      "linger" "enabled (the user service survives logout)"
  else
    doctor_warn "linger" "未开 ⇒ 注销后用户级服务会随之停止" \
      "sudo loginctl enable-linger $(id -un)" \
      "linger" "disabled => the user service stops at logout"
  fi
}

doctor_header() {
  if lang_is_en; then
    printf '\n🩺 Flute doctor · self-check (read-only; no auto-fix)\n'
    printf '   Checkout: %s\n' "$APP_DIR"
    printf '   Data: %s\n' "$DATA_DIR"
    printf '   Unit: %s\n' "$UNIT_FILE"
    printf '   Listen: %s:%s (WS %s)\n\n' "$HOST" "$PORT" "$WS_PORT"
  else
    printf '\n🩺 牧笛 doctor · 自检（只读 · 不自动修）\n'
    printf '   检出: %s\n' "$APP_DIR"
    printf '   数据: %s\n' "$DATA_DIR"
    printf '   单元: %s\n' "$UNIT_FILE"
    printf '   监听: %s:%s（WS %s）\n\n' "$HOST" "$PORT" "$WS_PORT"
  fi
}

# 静态面（免运行态即可判读；--no-enable 时也要跑）
doctor_static() {
  check_checkout
  check_interpreter
  check_deps
  check_data
  check_token
  check_unit
}

# 运行态面（需要服务在跑；无用户级 systemd 时降级为 WARN）
doctor_running() {
  check_service
  check_port
  check_api
}

doctor_tail() {
  check_linger
  if lang_is_en; then
    printf '\nSummary: %s FAIL / %s WARN\n' "$DOCTOR_FAILS" "$DOCTOR_WARNS"
    if [ "$DOCTOR_FAILS" -eq 0 ]; then
      printf 'Result: no FAIL => exit 0\n'
      return 0
    fi
    printf 'Result: FAIL present => exit 1 (every FAIL above includes a fix command)\n'
    return 1
  fi
  printf '\n小计: %s 项 FAIL / %s 项 WARN\n' "$DOCTOR_FAILS" "$DOCTOR_WARNS"
  if [ "$DOCTOR_FAILS" -eq 0 ]; then
    printf '结论: 无 FAIL ⇒ 退出码 0\n'
    return 0
  fi
  printf '结论: 有 FAIL ⇒ 退出码 1（上面每条 FAIL 都附了一条修复命令）\n'
  return 1
}

doctor_main() {
  doctor_header
  doctor_static
  doctor_running
  doctor_tail
}

# ══════════════════════════════════════════════════════════════════════════
# --uninstall · 停服务 + 删单元（数据默认保留）
# ══════════════════════════════════════════════════════════════════════════
uninstall_main() {
  printf '\n▶ 卸载牧笛（单元 %s）\n' "$UNIT_NAME.service"
  local what="停服务 + 删单元；**数据保留**"
  [ "$PURGE" -eq 1 ] && what="停服务 + 删单元 + **删数据目录** $DATA_DIR"
  if lang_is_en; then
    what="stop the service + remove the unit; **data kept**"
    [ "$PURGE" -eq 1 ] && what="stop the service + remove the unit + **delete the data directory** $DATA_DIR"
  fi
  if [ "$ASSUME_YES" -eq 0 ] && attach_input; then
    local _confirm_prompt="   确认：$what？y/N"
    lang_is_en && _confirm_prompt="   Confirm: $what? y/N"
    if ! confirm "$_confirm_prompt" "N"; then
      printf '   已取消（未做任何改动）\n'
      return 0
    fi
  fi
  if systemctl_available; then
    if [ -f "$UNIT_FILE" ] || unit_is_active; then
      if lang_is_en; then
        run "Disabling and stopping the service" systemctl --user disable --now "$UNIT_NAME.service" || true
      else
        run "停服务并取消开机自启" systemctl --user disable --now "$UNIT_NAME.service" || true
      fi
    else
      printf '   ℹ️  %s.service 未注册 ⇒ 无服务可停\n' "$UNIT_NAME"
    fi
    if systemctl --user is-failed --quiet "$UNIT_NAME.service" 2>/dev/null; then
      systemctl --user reset-failed "$UNIT_NAME.service" >/dev/null 2>&1 || true
    fi
  else
    printf '   ℹ️  无用户级 systemd ⇒ 跳过停服务（只删单元文件）\n'
  fi
  if [ -f "$UNIT_FILE" ]; then
    rm -f -- "$UNIT_FILE"
    printf '   ✅ 已删除单元: %s\n' "$UNIT_FILE"
  else
    printf '   ℹ️  单元文件不存在: %s\n' "$UNIT_FILE"
  fi
  if systemctl_available; then
    systemctl --user daemon-reload >/dev/null 2>&1 || true
  fi
  if [ "$PURGE" -eq 1 ]; then
    # 只删「本次安装会写的地方」；检出（app/）不动 —— 里面可能有你的本地改动。
    case "$DATA_DIR" in
      ''|/|"$HOME"|"$FLUTE_HOME") : ;;
      *) rm -rf -- "$DATA_DIR"; printf '   ✅ 已删除数据目录: %s\n' "$DATA_DIR" ;;
    esac
  else
    if [ -d "$DATA_DIR" ]; then
      printf '   ℹ️  数据保留在: %s（要连数据一起删 ⇒ 加 --purge）\n' "$DATA_DIR"
    else
      printf '   ℹ️  数据目录本就不存在: %s\n' "$DATA_DIR"
    fi
  fi
  printf '   检出保留在: %s（含 .admin_token；需要时自行删除）\n' "$APP_DIR"
  printf '\n✅ 卸载完成\n'
  return 0
}

# ══════════════════════════════════════════════════════════════════════════
# 安装六阶段
# ══════════════════════════════════════════════════════════════════════════

# ── 0 提问（唯一的对外监听确认；非交互不提问、不失败、不挂起）──────────
confirm_remote_bind() {
  case "$HOST" in
    127.0.0.1|localhost|"::1") return 0 ;;
  esac
  if [ "$ASSUME_YES" -eq 1 ]; then return 0; fi
  if attach_input; then
    if confirm "   地址 $HOST 非回环：将对本机之外监听（须自行确保防火墙/安全组），继续？y/N" "N"; then
      return 0
    fi
    printf '   ℹ️  已改用 127.0.0.1（要对外监听：重跑并答 y，或加 --yes）\n'
    HOST="127.0.0.1"
    return 0
  fi
  printf '   ℹ️  非交互且未加 --yes ⇒ 按给定地址 %s 继续（对外监听请自行确认网络边界）\n' "$HOST"
  return 0
}

# ── 1 prerequisites ───────────────────────────────────────────────────
stage_prerequisites() {
  local -a missing=() degraded=()
  if lang_is_en; then
    command -v git >/dev/null 2>&1 || missing+=("git (required)")
  else
    command -v git >/dev/null 2>&1 || missing+=("git（必需）")
  fi
  if ! command -v uv >/dev/null 2>&1; then
    if uv_self_fetch_available; then
      if lang_is_en; then
        degraded+=("uv not found — the installer will fetch uv $UV_PIN_VERSION (no sudo; SHA256 verified)")
      else
        degraded+=("无 uv —— 安装时将自取 uv $UV_PIN_VERSION（免 sudo · SHA256 校验）")
      fi
    else
      if lang_is_en; then
        degraded+=("uv not found and cannot be fetched (no artifact for this platform / no curl or wget) ⇒ falling back to python3 -m venv")
      else
        degraded+=("无 uv 且不能自取（平台无对应产物 / 无 curl 与 wget）⇒ 将回退 python3 -m venv")
      fi
    fi
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    if lang_is_en; then
      degraded+=("system python3 not found — the installer will fetch Python $PY_PIN (uv-managed; no sudo)")
    else
      degraded+=("无系统 python3 —— 将自取 Python $PY_PIN（uv 托管，免 sudo）")
    fi
  fi
  if ! systemctl_available; then
    if lang_is_en; then degraded+=("no user systemd — the service will not persist; everything else works"); else degraded+=("无用户级 systemd —— 服务不会常驻，其余可用"); fi
  fi
  if ! command -v loginctl >/dev/null 2>&1; then
    if lang_is_en; then degraded+=("loginctl — linger cannot be checked"); else degraded+=("loginctl —— 无法检查 linger"); fi
  fi
  if [ "${#missing[@]}" -gt 0 ]; then
    printf '⛔ 缺少必需前提（一次列全）：\n' >&2
    local m; for m in "${missing[@]}"; do printf '   - %s\n' "$m" >&2; done
    return 1
  fi
  if [ "${#degraded[@]}" -gt 0 ]; then
    printf '⚠️  降级项（不阻断安装）：\n'
    local d; for d in "${degraded[@]}"; do printf '   - %s\n' "$d"; done
  fi
  # 端口冲突：只有当持有者**不是本单元**时才算错（幂等重跑时端口本就该被自己占着）
  local ph=""
  ph="$(probe_host "$HOST")"
  if tcp_probe "$ph" "$PORT" && ! unit_is_active; then
    printf '⛔ 端口 %s 已被占用，且持有者不是 %s.service\n' "$PORT" "$UNIT_NAME" >&2
    printf '   换端口：--port <空闲端口>；或先停掉占用者\n' >&2
    return 1
  fi
  # 需要 sudo 的项**显式提示**，不在脚本里静默提权
  if command -v loginctl >/dev/null 2>&1; then
    local linger=""
    linger="$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)"
    if [ "$linger" != "yes" ]; then
      printf '   ⚠️  linger 未开：注销后用户级服务会随之停止。需要时自行执行（本脚本不静默提权）：\n'
      printf '        sudo loginctl enable-linger %s\n' "$(id -un)"
    fi
  fi
  printf '   ✅ 前提检查通过（git；uv 与 Python 由安装器自取或复用本机）\n'
}

# ── 2 repository ──────────────────────────────────────────────────────
resolve_repo_url() {
  if [ -n "$REPO_URL" ]; then printf '%s\n' "$REPO_URL"; return 0; fi
  if [ -n "${FLUTE_REPO_URL:-}" ]; then printf '%s\n' "$FLUTE_REPO_URL"; return 0; fi
  # 本脚本已在某个 git 检出内 ⇒ 用该检出作为来源（本地路径，离线可用）。
  # 参数化：脚本里**不写死**任何仓库地址（地址属部署信息）。
  if [ -n "$SCRIPT_REPO" ] && git -C "$SCRIPT_REPO" rev-parse --show-toplevel >/dev/null 2>&1; then
    printf '%s\n' "$SCRIPT_REPO"; return 0
  fi
  printf '⛔ 未指定仓库来源：请用 --repo-url 或设 FLUTE_REPO_URL（本脚本不在 git 检出内）\n' >&2
  return 1
}

stage_repository() {
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "取代码到 $APP_DIR（已存在则复用，不重新 clone）" "check out $APP_DIR (reuse if present, no re-clone)"; return 0; fi
  if [ -e "$APP_DIR" ]; then
    if [ ! -d "$APP_DIR/.git" ]; then
      printf '⛔ %s 已存在且不是 git 检出 —— 拒绝覆盖（换个 --dir，或自行处理该目录）\n' "$APP_DIR" >&2
      return 1
    fi
    printf '   ℹ️  复用既有检出（不重新 clone、不动任何本地改动）: %s\n' "$APP_DIR"
    return 0
  fi
  local url=""
  url="$(resolve_repo_url)" || return 1
  printf '   ℹ️  从 %s 取代码 → %s\n' "$url" "$APP_DIR"
  mkdir -p "$(dirname -- "$APP_DIR")"
  run "git clone" retry 3 git clone --quiet "$url" "$APP_DIR" || {
    printf '⛔ 仓库拉取失败：%s 取不下来（网络不可达 / 地址错误 / 无权限）\n' "$url" >&2
    return 1
  }
  if [ ! -f "$APP_DIR/server.py" ]; then
    printf '⛔ 拉下来的检出里没有 server.py —— 仓库地址不对？\n' >&2
    return 1
  fi
}

# ── 3 interpreter ─────────────────────────────────────────────────────
# 来源顺序见「解释器来源」段：FLUTE_PYTHON → 牧羊人 install.json → 自己的内置包 → 自取。
# 无论来源是谁，**venv 永远建在 $APP_DIR/.venv**，建完必须自证 Python $PY_PIN_VERSION
#（「解释器存在 ≠ 版本对」—— 装出一个版本不符的实例比装不上更难查）。
stage_interpreter() {
  if [ -x "$VENV_PY" ]; then
    local _old=""
    _old="$(py_pin_version_of "$VENV_PY")"
    if [ "$_old" != "$PY_PIN_VERSION" ]; then
      printf '⛔ 既有解释器版本不符：%s 自报「%s」，pin 要求 Python %s\n' \
        "$VENV_PY" "${_old:-取不到版本}" "$PY_PIN_VERSION" >&2
      printf '   ➜ 重建：rm -rf %s 后重跑本安装器\n' "$APP_DIR/.venv" >&2
      return 1
    fi
    printf '   ℹ️  复用既有解释器: %s（Python %s）\n' "$VENV_PY" "$_old"
    return 0
  fi
  local _rc=0
  resolve_interpreter || _rc=$?
  if [ "$_rc" -eq 2 ]; then return 1; fi     # 显式指定但不可用 ⇒ 已报错，必须失败
  if [ "$_rc" -eq 1 ]; then                  # ④ 回落：自取 uv + uv python install
    if [ "$DRY_RUN" -eq 1 ]; then
      dry_skip "在 $APP_DIR/.venv 建解释器（自取 uv + uv python install $PY_PIN；需网络）" "create the interpreter at $APP_DIR/.venv (fetch uv + uv python install $PY_PIN; network required)"
      return 0
    fi
    mkdir -p "$FLUTE_HOME"
    ensure_uv_once || return 1
    bootstrap_python || return 1
    run_in_dir "$APP_DIR" "uv venv（Python $PY_PIN）" "$UV_CMD" venv --python "$PY_PATH" "$APP_DIR/.venv" || return 1
    FLUTE_PY_SOURCE="uv-managed"
    _assert_venv_pin || return 1
    return 0
  fi
  if [ "$DRY_RUN" -eq 1 ]; then
    dry_skip "用 $FLUTE_PY_SOURCE 的解释器建 $APP_DIR/.venv（Python $PY_PIN_VERSION）" "create $APP_DIR/.venv with the $FLUTE_PY_SOURCE interpreter (Python $PY_PIN_VERSION)"
    return 0
  fi
  mkdir -p "$FLUTE_HOME"
  if [ "$FLUTE_PY_SOURCE" = "bundle" ]; then
    flute_bundle_install "$FLUTE_BUNDLE_WANTED" python || return 1
  elif [ "$FLUTE_PY_SOURCE" = "shepherd" ]; then
    # 解释器是借的，uv 与**离线依赖材料**仍取牧笛自己的（有内置包就走内置包）：
    #   · 牧羊人的 cache 里可能是别的 websockets 版本，离线解析会漂
    #   · 没有内置包 ⇒ 只用借来的解释器，依赖交给阶段 4 的 cache / 联网判定
    local _ownb=""
    _ownb="$(flute_bundle_candidate)"
    if [ -n "$_ownb" ]; then
      flute_bundle_install "$_ownb" tools || return 1
      FLUTE_UV_HINT="$FLUTE_HOME/tools/$UV_ENTRY/uv"
      FLUTE_CACHE_HINT="$FLUTE_HOME/tools/uv-cache"
    fi
  fi
  if ensure_uv_once; then
    run_in_dir "$APP_DIR" "uv venv（Python $PY_PIN_VERSION）" \
      "$UV_CMD" venv --python "$FLUTE_PY_PATH" "$APP_DIR/.venv" || return 1
  elif ! run "$FLUTE_PY_PATH -m venv" "$FLUTE_PY_PATH" -m venv "$APP_DIR/.venv"; then
    # 兜底路径依赖 ensurepip（Debian/Ubuntu 拆在 python3-venv 包里）。Python 的英文报错
    # 原样保留（要用户自己看懂「哪一条 apt」），但**追加一行**可复制的修复指引。
    printf '   ➜ 修复: %s\n' "$(venv_fix_hint)" >&2
    return 1
  fi
  _assert_venv_pin || return 1
  return 0
}

# 建完必须自证：venv 里的解释器版本 == pin
_assert_venv_pin() {
  local _v=""
  _v="$(py_pin_version_of "$VENV_PY")"
  if [ "$_v" != "$PY_PIN_VERSION" ]; then
    printf '⛔ venv 解释器自证不符：%s 自报「%s」，pin 要求 Python %s\n' \
      "$VENV_PY" "${_v:-取不到版本}" "$PY_PIN_VERSION" >&2
    return 1
  fi
  printf '   ✅ 解释器就绪：%s（Python %s · 来源 %s）\n' "$VENV_PY" "$_v" "${FLUTE_PY_SOURCE:-既有}"
  return 0
}

venv_fix_hint() {
  printf 'Ubuntu/Debian: sudo apt-get install -y python3-venv；或改用 uv（curl -LsSf https://astral.sh/uv/install.sh | sh）后重跑'
}

# ── 4 dependencies ────────────────────────────────────────────────────
# 只装仓库里的 requirements.txt（版本单一真源在本仓，不在脚本里另抄）。
# 离线优先：手上有 uv cache（牧羊人的 / 自己内置包的）就**只**用 `--offline`；
# 失败即失败 —— **绝不静默联网**（设计 §11：宁可失败，也不悄悄下载）。要联网必须显式
# `FLUTE_DEPS_ONLINE=1`。
stage_dependencies() {
  local req="$APP_DIR/requirements.txt"
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "按 $req 装依赖（websockets；有 uv cache 则 --offline）" "install dependencies from $req (websockets; use --offline when a uv cache exists)"; return 0; fi
  if [ ! -f "$req" ]; then
    printf '⛔ 检出里缺 requirements.txt: %s\n' "$req" >&2
    return 1
  fi
  # 幂等重跑时阶段 3 早退 ⇒ 这里补一次来源探测（只读；否则 uv cache 无从得知）
  if [ -z "${FLUTE_CACHE_HINT:-}${SHEPHERD_CACHE:-}" ]; then
    shepherd_probe >/dev/null 2>&1 || true
    [ -z "${FLUTE_CACHE_HINT:-}" ] && [ -d "$FLUTE_HOME/tools/uv-cache" ] && FLUTE_CACHE_HINT="$FLUTE_HOME/tools/uv-cache"
  fi
  local -a caches=()
  local _n=0 _cache="" _ok=0
  mapfile -t caches < <(uv_cache_candidates)
  _n="${#caches[@]}"
  if [ "$FLUTE_DEPS_ONLINE" = "1" ]; then
    printf '   ℹ️  FLUTE_DEPS_ONLINE=1 ⇒ 显式改走联网安装（不使用 uv cache）\n'
    _n=0
  fi
  if [ "$_n" -gt 0 ] && ensure_uv_once; then
    for _cache in "${caches[@]}"; do
      printf '   ⏳ 离线装依赖（--offline · cache=%s）… ' "$_cache"
      if UV_CACHE_DIR="$_cache" UV_OFFLINE=1 "$UV_CMD" pip install --quiet --offline \
          --python "$VENV_PY" -r "$req" >>"$LOG" 2>&1; then
        printf '✅\n'
        _ok=1
        printf '   ℹ️  依赖全部来自本地 uv cache（零网络请求）\n'
        break
      fi
      printf '↷ cache 不满足，换下一个\n'
    done
    if [ "$_ok" -ne 1 ] && [ "$FLUTE_DEPS_ONLINE" != "1" ]; then
      # 离线优先是本意，但「cache 里没有这个版本」在首次安装时很常见（牧羊人的 cache
      # 只为内核依赖预热过）。这里**明确告知后**改走联网，不是静默下载。
      printf '   ⚠️  本地 uv cache 不满足 %s（首次安装常见）⇒ 自动改走联网安装\n' "$req" >&2
      printf '   ⏳ 联网装依赖… '
      if run_in_dir "$APP_DIR" "uv pip install -r requirements.txt" \
          "$UV_CMD" pip install --quiet --python "$VENV_PY" -r "$req"; then
        printf '✅\n'
        _ok=1
      else
        printf '✗\n'
      fi
    fi
    if [ "$_ok" -ne 1 ]; then
      printf '⛔ 离线依赖解析失败：%s 在可用的 uv cache 下装不上，联网也没成\n' "$req" >&2
      printf '   ➜ 先确认网络可达 pypi.org；或显式联网重跑：FLUTE_DEPS_ONLINE=1\n' >&2
      printf '   ➜ 离线部署：在联网机跑 bash scripts/bundle/build.sh --pin 重建内置包，再把 bundle 一起带过去\n' >&2
      printf '   日志: %s\n' "$LOG" >&2
      return 1
    fi
  elif ensure_uv_once; then
    # 手上没有任何 cache ⇒ 只能联网（**明说**，不是静默）
    printf '   ℹ️  无可用 uv cache ⇒ 联网装依赖（uv pip install）\n'
    run_in_dir "$APP_DIR" "uv pip install -r requirements.txt" \
      "$UV_CMD" pip install --quiet --python "$VENV_PY" -r "$req" || {
      printf '⛔ 依赖安装失败：uv pip install 未通过（日志: %s）\n' "$LOG" >&2
      return 1
    }
  else
    if ! run "pip install -r requirements.txt" "$VENV_PY" -m pip install --quiet -r "$req"; then
      printf '⛔ 依赖安装失败：pip install 未通过（日志: %s）\n' "$LOG" >&2
      printf '   ➜ 修复: %s\n' "$(venv_fix_hint)" >&2
      return 1
    fi
  fi
  # 硬闸：解释器存在 ≠ 依赖装得上（静默失败的经典形态）
  if ! "$VENV_PY" -c 'import websockets' >/dev/null 2>&1; then
    printf '⛔ 解释器里 import websockets 失败 —— WS 长连接是 A2A 传输面，残缺实例不如不装\n' >&2
    return 1
  fi
  printf '   ✅ 依赖装齐（websockets %s）\n' "$("$VENV_PY" -c 'import websockets; print(websockets.__version__)' 2>/dev/null)"
}

# ── 5 service ─────────────────────────────────────────────────────────
stage_service() {
  local rendered=""
  rendered="$(render_unit)"
  if [ "$DRY_RUN" -eq 1 ]; then
    dry_skip "渲染并安装用户级单元 → $UNIT_FILE" "render and install the user unit → $UNIT_FILE"
    [ "$ENABLE" -eq 1 ] && dry_skip "systemctl --user enable --now $UNIT_NAME.service" "systemctl --user enable --now $UNIT_NAME.service" || true
    return 0
  fi
  mkdir -p "$UNIT_DIR" "$DATA_DIR"
  if [ -f "$UNIT_FILE" ]; then
    local tmp=""
    tmp="$(mktemp)"
    printf '%s\n' "$rendered" >"$tmp"
    if cmp -s "$tmp" "$UNIT_FILE"; then
      printf '   ℹ️  单元内容与本次渲染一致 ⇒ 不重写: %s\n' "$UNIT_FILE"
      rm -f "$tmp"
    elif [ "$FORCE" -eq 1 ]; then
      mv "$tmp" "$UNIT_FILE"
      printf '   ✅ 已按 --force 覆盖单元: %s\n' "$UNIT_FILE"
    else
      rm -f "$tmp"
      printf '   ⚠️  单元内容与本次渲染不同 ⇒ **不覆盖**（可能是你改过的）: %s\n' "$UNIT_FILE"
      printf '       要按本次参数重写 ⇒ 加 --force；只看本次会渲染成什么 ⇒ bash %s doctor（静态面）/ 直接读上面三行参数\n' "$SCRIPT_DIR/install.sh"
    fi
  else
    printf '%s\n' "$rendered" >"$UNIT_FILE"
    printf '   ✅ 已落单元: %s\n' "$UNIT_FILE"
  fi
  if systemctl_available; then
    systemctl --user daemon-reload >/dev/null 2>&1 || true
  fi
  if [ "$ENABLE" -eq 0 ]; then
    printf '   ℹ️  --no-enable：不启动。要启动：systemctl --user enable --now %s.service\n' "$UNIT_NAME"
    return 0
  fi
  if ! systemctl_available; then
    printf '   ⚠️  无用户级 systemd ⇒ 单元已落盘但不启动。手动起：%s %s/server.py --host %s --port %s\n' \
      "$VENV_PY" "$APP_DIR" "$HOST" "$PORT"
    ENABLE=0
    return 0
  fi
  run "systemctl --user enable --now $UNIT_NAME.service" \
    systemctl --user enable --now "$UNIT_NAME.service" || {
    printf '⛔ 服务启动失败：systemctl --user enable --now %s.service 未通过\n' "$UNIT_NAME" >&2
    printf '   诊断: systemctl --user status %s.service；journalctl --user -u %s.service -n 50 --no-pager\n' \
      "$UNIT_NAME" "$UNIT_NAME" >&2
    return 1
  }
}

# ── 6 verify ──────────────────────────────────────────────────────────
# 安装即验收：端口通 + API 200 + 令牌在位（运行态）；静态面始终验。
stage_verify() {
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "验收（静态面 + 运行态：端口通 / API 200）" "verify (static checks + runtime: port reachable / API 200)"; return 0; fi
  local ph="" i=0
  ph="$(probe_host "$HOST")"
  if [ "$ENABLE" -eq 1 ]; then
    printf '   ⏳ 等服务监听 %s:%s …' "$ph" "$PORT"
    while [ "$i" -lt 40 ]; do
      tcp_probe "$ph" "$PORT" && break
      i=$((i + 1))
      sleep 0.5
    done
    if [ "$i" -ge 40 ]; then
      printf ' ❌\n'
      printf '⛔ 服务未在 20s 内监听 %s:%s —— 安装失败（单元与数据都留着，便于诊断）\n' "$ph" "$PORT" >&2
      printf '   journalctl --user -u %s.service -n 50 --no-pager\n' "$UNIT_NAME" >&2
      return 1
    fi
    printf ' ✅\n'
  fi
  printf '\n'
  doctor_header
  # 运行态检查「实际执行了吗」——决定派生现象（令牌等）能否升格为 FAIL。
  # --no-enable / 无用户级 systemd ⇒ 本轮不跑运行态检查 ⇒ 一律不判 FAIL。
  if [ "$ENABLE" -eq 1 ]; then DOCTOR_LIVE=1; else DOCTOR_LIVE=0; fi
  doctor_static
  if [ "$ENABLE" -eq 1 ]; then
    doctor_running
  else
    printf '[skip] 运行态检查（本次未启动服务：--no-enable 或无用户级 systemd）\n'
  fi
  doctor_tail || {
    printf '⛔ 验收未通过：见上面 FAIL 行\n' >&2
    return 1
  }
}

# ── 主流程 ────────────────────────────────────────────────────────────
main() {
  confirm_remote_bind
  warn_unit_dir_home_mismatch
  sayf '🎵 牧笛一键安装 · dir=%s · data=%s · 监听=%s:%s（WS %s）· 单元=%s%s\n' \
       '🎵 Flute Post installer · dir=%s · data=%s · listen=%s:%s (WS %s) · unit=%s%s\n' \
    "$APP_DIR" "$DATA_DIR" "$HOST" "$PORT" "$WS_PORT" "$UNIT_NAME" \
    "$([ "$DRY_RUN" -eq 1 ] && printf ' · DRY-RUN')"
  step "1/6 prerequisites";  stage_prerequisites || return 1
  step "2/6 repository";     stage_repository    || return 1
  step "3/6 interpreter";    stage_interpreter   || return 1
  step "4/6 dependencies";   stage_dependencies  || return 1
  step "5/6 service";        stage_service       || return 1
  step "6/6 verify";         stage_verify        || return 1
  stage_complete
}

stage_complete() {
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "打印收尾指引" "print the completion guide"; return 0; fi
  sayf '\n✅ 安装完成\n' '\n✅ Installation complete\n'
  sayf '   检出:  %s\n' '   Checkout: %s\n' "$APP_DIR"
  sayf '   数据:  %s（flute.db）\n' '   Data: %s (flute.db)\n' "$DATA_DIR"
  sayf '   监听:  http://%s:%s（WS ws://%s:%s/ws）\n' '   Listen: http://%s:%s (WS ws://%s:%s/ws)\n' \
    "$(probe_host "$HOST")" "$PORT" "$(probe_host "$HOST")" "$WS_PORT"
  sayf '   单元:  %s.service（%s）\n' '   Unit: %s.service (%s)\n' "$UNIT_NAME" "$UNIT_DIR"
  sayf '   令牌:  %s/.admin_token（0600；内容不打印，注册 Agent 时用）\n' '   Token: %s/.admin_token (0600; value not printed; use it to register an Agent)\n' "$APP_DIR"
  say '   下一步:' '   Next steps:'
  sayf '     · 自检:      bash %s doctor\n' '     · Doctor:    bash %s doctor\n' "$SCRIPT_DIR/install.sh"
  sayf '     · 看日志:    journalctl --user -u %s.service -n 50 --no-pager\n' '     · Logs:      journalctl --user -u %s.service -n 50 --no-pager\n' "$UNIT_NAME"
  sayf '     · 卸载:      bash %s --uninstall [--purge]\n' '     · Uninstall: bash %s --uninstall [--purge]\n' "$SCRIPT_DIR/install.sh"
  say '   重跑本脚本 = 幂等补差（不重建检出 / 不重写你改过的单元）' '   Re-run this script = idempotent repair (no checkout rebuild / no overwrite of your unit)'
}

# 语言选择放在所有参数/路径校验之后、任何落盘或 doctor 输出之前。
lang_select

if [ "$DOCTOR" -eq 1 ]; then
  doctor_main
  exit $?
fi
if [ "$UNINSTALL" -eq 1 ]; then
  uninstall_main
  exit $?
fi

rc=0
main || rc=$?
if [ "$LOG_READY" -eq 1 ]; then redact_log; fi
if [ "$rc" -ne 0 ]; then
  sayf '\n❌ 安装失败（阶段 1-6 见上%s）\n' '\n❌ Installation failed (see stages 1-6 above%s)\n' \
    "$([ "$LOG_READY" -eq 1 ] && printf "；日志已脱敏: $LOG")" >&2
  exit "$rc"
fi
exit 0
