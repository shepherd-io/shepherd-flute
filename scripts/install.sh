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
# 自取工具链（免 sudo；方式照上游框架安装器）
#   · uv     —— 按本机 <os>-<arch> 取 pinned 官方产物，落地前**一律 SHA256 校验**
#   · Python —— 交给 uv 托管（uv python install），显式钉 major.minor（PY_PIN）
#   兜底：python3 -m venv（依赖 ensurepip）。机器**有** python3 只是「可复用」，不是前提。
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
#   -h | --help
#
# doctor（只读 · 不自动修）
#   一行一检查 `[OK]/[WARN]/[FAIL] <检查项> — <结论>`；非 OK 附**一条**修复命令。
#   退出码：无 FAIL ⇒ 0；有 FAIL ⇒ 1。
#   检查项：检出 / 解释器 / 运行期依赖 / 数据目录 / 管理令牌 / 服务单元 /
#           服务状态 / 端口连通 / API 探活（GET /api/v1/protocol 期望 200）
#
# 环境变量
#   FLUTE_HOME              产地根（默认 $HOME/.shepherd-flute）
#   FLUTE_REPO_URL          仓库来源（等价 --repo-url）
#   FLUTE_UV_URL            自取 uv 的地址（可给本地路径 / file://，离线与测试用）
#   FLUTE_UV_SHA256         该下载物的期望 SHA256（默认取 pin 表）
#   FLUTE_UV_MIRROR         镜像基址：主源不可达时改用 <MIRROR>/<sha256>/<产物名>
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

# ══ 自取工具链 · Self-bootstrapped toolchain ═══════════════════════════════
# 单一真源：uv 的版本 / URL / SHA256 与 Python 的 pin **只在本块出现**；各处引用这些
# 变量，不另抄一份。
#
# ⚠️ UV_PIN_SHA256 是**现取真值**（不是占位、不是估计）：
#    · 与上游框架仓 scripts/install.sh 的 pin 块**同源同值**（两仓自取同一份官方产物，
#      版本漂移时两处必须一起改）；
#    · 其中 linux-x86_64 于 2026-10-09 从官方 release 重新下载后用 `sha256sum` 复算，
#      与本表逐字一致。
#    换版本时必须连同 URL 一起换（两者来自同一次下载）。
UV_PIN_VERSION="0.12.3"
#: Python 只钉 major.minor（补丁号由 uv 下载侧决定）。3.12 = 本仓 CI 矩阵所在版本，
#: 也是服务端「3.11+」要求内的稳定选择。
PY_PIN="3.12"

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

# help = 脚本头部那段连续注释（`#` 开头），从第 2 行到第一行非注释为止。
usage() { awk 'NR>1 && /^#/ { sub(/^# ?/, ""); print; next } NR>1 { exit }' "$0"; }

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
    -h|--help)     usage; exit 0 ;;
    *) printf '未知参数: %s（-h 看用法）\n' "$1" >&2; exit 2 ;;
  esac
done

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
dry_skip() { printf '   ℹ️  [dry-run] 将 %s\n' "$1"; }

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

doctor_ok()   { printf '[OK]   %s — %s\n' "$1" "$2"; }
doctor_warn() {
  DOCTOR_WARNS=$((DOCTOR_WARNS + 1))
  printf '[WARN] %s — %s\n' "$1" "$2"
  [ -n "${3:-}" ] && printf '       修复: %s\n' "$3"
  return 0
}
doctor_fail() {
  DOCTOR_FAILS=$((DOCTOR_FAILS + 1))
  printf '[FAIL] %s — %s\n' "$1" "$2"
  [ -n "${3:-}" ] && printf '       修复: %s\n' "$3"
  return 0
}

check_checkout() {
  if [ -f "$APP_DIR/server.py" ] && [ -f "$APP_DIR/db.py" ]; then
    doctor_ok "检出" "$APP_DIR（server.py + db.py 在位）"
  else
    doctor_fail "检出" "缺 server.py / db.py: $APP_DIR" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'"
  fi
}

check_interpreter() {
  if [ -x "$VENV_PY" ]; then
    doctor_ok "解释器" "$VENV_PY"
  else
    doctor_fail "解释器" "不可执行: $VENV_PY" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'"
  fi
}

check_deps() {
  if [ ! -x "$VENV_PY" ]; then
    doctor_fail "运行期依赖" "解释器缺失 ⇒ 无法判断 websockets" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'"
    return 0
  fi
  local ver=""
  ver="$("$VENV_PY" -c 'import websockets; print(websockets.__version__)' 2>/dev/null || true)"
  if [ -n "$ver" ]; then
    doctor_ok "运行期依赖" "websockets $ver（WS 长连接可用）"
  else
    doctor_fail "运行期依赖" "解释器里 import websockets 失败 —— 服务端会降级成「只启 HTTP」" \
      "bash '$SCRIPT_DIR/install.sh' --dir '$APP_DIR'"
  fi
}

check_data() {
  if [ ! -d "$DATA_DIR" ]; then
    doctor_fail "数据目录" "不存在: $DATA_DIR" \
      "bash '$SCRIPT_DIR/install.sh' --data-dir '$DATA_DIR'"
    return 0
  fi
  if [ ! -w "$DATA_DIR" ]; then
    doctor_fail "数据目录" "不可写: $DATA_DIR" "chmod u+w '$DATA_DIR'"
    return 0
  fi
  if [ -f "$DATA_DIR/flute.db" ]; then
    if [ -w "$DATA_DIR/flute.db" ]; then
      doctor_ok "数据目录" "$DATA_DIR（flute.db 在位且可写）"
    else
      doctor_fail "数据目录" "flute.db 可写位缺失: $DATA_DIR/flute.db" "chmod u+w '$DATA_DIR/flute.db'"
    fi
  else
    doctor_warn "数据目录" "$DATA_DIR 可写，但尚无 flute.db（服务端首次启动时创建）" \
      "systemctl --user start $UNIT_NAME.service"
  fi
}

check_token() {
  local f="$APP_DIR/.admin_token"
  if [ ! -f "$f" ]; then
    # 令牌由**服务端首次启动**生成 ⇒ 「没起过服务」会让它必然缺席。
    # 这是派生现象、不是独立缺陷：服务在跑却缺令牌才算 FAIL，否则只 WARN。
    if unit_is_active; then
      doctor_fail "管理令牌" "服务在跑却缺 $f（服务端启动时该生成它）" \
        "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager"
    else
      doctor_warn "管理令牌" "缺 $f（服务端**首次启动**时生成；本实例还没起过）" \
        "systemctl --user start $UNIT_NAME.service"
    fi
    return 0
  fi
  local mode=""
  mode="$(stat -c '%a' "$f" 2>/dev/null || stat -f '%Lp' "$f" 2>/dev/null || true)"
  if [ "$mode" = "600" ]; then
    doctor_ok "管理令牌" ".admin_token 在位，权限 0600（内容不打印）"
  else
    doctor_warn "管理令牌" ".admin_token 在位但权限为 ${mode:-未知}（期望 600）" "chmod 600 '$f'"
  fi
}

check_unit() {
  if [ ! -f "$UNIT_FILE" ]; then
    doctor_fail "服务单元" "缺 $UNIT_FILE" \
      "bash '$SCRIPT_DIR/install.sh' --unit-name '$UNIT_NAME' --unit-dir '$UNIT_DIR'"
    return 0
  fi
  if command -v systemd-analyze >/dev/null 2>&1; then
    local bad=""
    bad="$(systemd-analyze verify "$UNIT_FILE" 2>&1 | grep -F "$UNIT_FILE" || true)"
    if [ -n "$bad" ]; then
      doctor_fail "服务单元" "systemd-analyze 对本单元有告警" \
        "systemd-analyze verify '$UNIT_FILE'"
      return 0
    fi
  fi
  doctor_ok "服务单元" "$UNIT_FILE（systemd 静态校验无本单元告警）"
}

check_service() {
  if ! systemctl_available; then
    doctor_warn "服务状态" "无用户级 systemd ⇒ 服务不会常驻（其余可用）" \
      "在有用户级 systemd 的机器上重跑安装器"
    return 0
  fi
  if unit_is_active; then
    doctor_ok "服务状态" "$UNIT_NAME.service = active"
  else
    doctor_fail "服务状态" "$UNIT_NAME.service 未在跑" \
      "systemctl --user start $UNIT_NAME.service"
  fi
}

check_port() {
  local ph=""
  ph="$(probe_host "$HOST")"
  if tcp_probe "$ph" "$PORT"; then
    doctor_ok "端口连通" "$ph:$PORT（HTTP；WS 期望 $WS_PORT）"
  else
    doctor_fail "端口连通" "$ph:$PORT 连不上" \
      "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager"
  fi
}

check_api() {
  local ph=""
  ph="$(probe_host "$HOST")"
  if api_probe "$ph" "$PORT"; then
    doctor_ok "API 探活" "GET /api/v1/protocol → 200"
  else
    doctor_fail "API 探活" "GET /api/v1/protocol 未返回 200" \
      "journalctl --user -u $UNIT_NAME.service -n 50 --no-pager"
  fi
}

check_linger() {
  command -v loginctl >/dev/null 2>&1 || return 0
  local linger=""
  linger="$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)"
  if [ "$linger" = "yes" ]; then
    doctor_ok "linger" "已开（注销后用户级服务继续常驻）"
  else
    doctor_warn "linger" "未开 ⇒ 注销后用户级服务会随之停止" \
      "sudo loginctl enable-linger $(id -un)"
  fi
}

doctor_header() {
  printf '\n🩺 牧笛 doctor · 自检（只读 · 不自动修）\n'
  printf '   检出: %s\n' "$APP_DIR"
  printf '   数据: %s\n' "$DATA_DIR"
  printf '   单元: %s\n' "$UNIT_FILE"
  printf '   监听: %s:%s（WS %s）\n\n' "$HOST" "$PORT" "$WS_PORT"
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
  if [ "$ASSUME_YES" -eq 0 ] && attach_input; then
    if ! confirm "   确认：$what？y/N" "N"; then
      printf '   已取消（未做任何改动）\n'
      return 0
    fi
  fi
  if systemctl_available; then
    if [ -f "$UNIT_FILE" ] || unit_is_active; then
      run "停服务并取消开机自启" systemctl --user disable --now "$UNIT_NAME.service" || true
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
  command -v git >/dev/null 2>&1 || missing+=("git（必需）")
  if ! command -v uv >/dev/null 2>&1; then
    if uv_self_fetch_available; then
      degraded+=("无 uv —— 安装时将自取 uv $UV_PIN_VERSION（免 sudo · SHA256 校验）")
    else
      degraded+=("无 uv 且不能自取（平台无对应产物 / 无 curl 与 wget）⇒ 将回退 python3 -m venv")
    fi
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    degraded+=("无系统 python3 —— 将自取 Python $PY_PIN（uv 托管，免 sudo）")
  fi
  systemctl_available || degraded+=("无用户级 systemd —— 服务不会常驻，其余可用")
  command -v loginctl >/dev/null 2>&1 || degraded+=("loginctl —— 无法检查 linger")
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
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "取代码到 $APP_DIR（已存在则复用，不重新 clone）"; return 0; fi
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
stage_interpreter() {
  if [ "$DRY_RUN" -eq 1 ]; then
    dry_skip "在 $APP_DIR/.venv 建解释器（自取 uv + Python $PY_PIN 优先，兜底 python3 -m venv）"
    return 0
  fi
  if [ -x "$VENV_PY" ]; then
    printf '   ℹ️  复用既有解释器: %s\n' "$VENV_PY"
    return 0
  fi
  mkdir -p "$FLUTE_HOME"
  if ensure_uv_once; then
    bootstrap_python || return 1
    run_in_dir "$APP_DIR" "uv venv（Python $PY_PIN）" "$UV_CMD" venv --python "$PY_PATH" "$APP_DIR/.venv" || return 1
    return 0
  fi
  # 兜底路径依赖 ensurepip（Debian/Ubuntu 拆在 python3-venv 包里）。Python 的英文报错
  # 原样保留（要用户自己看懂「哪一条 apt」），但**追加一行**可复制的修复指引。
  if ! run "python3 -m venv" python3 -m venv "$APP_DIR/.venv"; then
    printf '   ➜ 修复: %s\n' "$(venv_fix_hint)" >&2
    return 1
  fi
}

venv_fix_hint() {
  printf 'Ubuntu/Debian: sudo apt-get install -y python3-venv；或改用 uv（curl -LsSf https://astral.sh/uv/install.sh | sh）后重跑'
}

# ── 4 dependencies ────────────────────────────────────────────────────
# 只装仓库里的 requirements.txt（版本单一真源在本仓，不在脚本里另抄）。
stage_dependencies() {
  local req="$APP_DIR/requirements.txt"
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "按 $req 装依赖（websockets）"; return 0; fi
  if [ ! -f "$req" ]; then
    printf '⛔ 检出里缺 requirements.txt: %s\n' "$req" >&2
    return 1
  fi
  # 安装器选择：uv 优先（本机已有 / 自取到私有 store 都算），venv 自带 pip 兜底。
  # 这里必须再解析一次 uv：幂等重跑时阶段 3 早退（解释器已存在），$UV_CMD 可能还是空的。
  if ensure_uv_once; then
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
    dry_skip "渲染并安装用户级单元 → $UNIT_FILE"
    [ "$ENABLE" -eq 1 ] && dry_skip "systemctl --user enable --now $UNIT_NAME.service" || true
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
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "验收（静态面 + 运行态：端口通 / API 200）"; return 0; fi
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
  printf '🎵 牧笛一键安装 · dir=%s · data=%s · 监听=%s:%s（WS %s）· 单元=%s%s\n' \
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
  if [ "$DRY_RUN" -eq 1 ]; then dry_skip "打印收尾指引"; return 0; fi
  printf '\n✅ 安装完成\n'
  printf '   检出:  %s\n' "$APP_DIR"
  printf '   数据:  %s（flute.db）\n' "$DATA_DIR"
  printf '   监听:  http://%s:%s（WS ws://%s:%s/ws）\n' "$(probe_host "$HOST")" "$PORT" "$(probe_host "$HOST")" "$WS_PORT"
  printf '   单元:  %s.service（%s）\n' "$UNIT_NAME" "$UNIT_DIR"
  printf '   令牌:  %s/.admin_token（0600；内容不打印，注册 Agent 时用）\n' "$APP_DIR"
  printf '   下一步:\n'
  printf '     · 自检:      bash %s doctor\n' "$SCRIPT_DIR/install.sh"
  printf '     · 看日志:    journalctl --user -u %s.service -n 50 --no-pager\n' "$UNIT_NAME"
  printf '     · 卸载:      bash %s --uninstall [--purge]\n' "$SCRIPT_DIR/install.sh"
  printf '   重跑本脚本 = 幂等补差（不重建检出 / 不重写你改过的单元）\n'
}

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
  printf '\n❌ 安装失败（阶段 1-6 见上%s）\n' "$([ "$LOG_READY" -eq 1 ] && printf "；日志已脱敏: $LOG")" >&2
  exit "$rc"
fi
exit 0
