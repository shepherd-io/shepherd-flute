#!/usr/bin/env bash
# install.sh — 牧笛 Hermes 适配器安装器（适配器版本 1.6.0）
#
# 一条命令（BASE = 牧笛服务地址，例如 http://<host>:8765）:
#   curl -fsSL "$BASE/adapters/hermes/1.6.0/install.sh" | bash -s -- "$BASE"
# 已经下载到本地:
#   bash install.sh "$BASE"
# 也可以用环境变量（脚本里**没有**默认端点，地址必须由调用方给）:
#   FLUTE_BASE="$BASE" bash install.sh
#
# **开源仓里直接装**（不走网络，从本目录读文件 + 校验）:
#   bash adapters/hermes/1.6.0/install.sh
#   —— 不给 BASE 且本目录有 manifest.json ⇒ 本地模式
#
# 落点: $HERMES_AGENT_HOME/plugins/platforms/flute
#   默认 HERMES_AGENT_HOME=$HOME/.hermes/hermes-agent（Hermes 官方安装位置）
#
# 备份落点（1.6.0 起）: ${FLUTE_BACKUP_ROOT:-$HOME/.hermes/plugin-backups/flute}
#   ⚠ 1.5.0 及更早版本把备份写成 `$TARGET.bak.<时间戳>`，也就是**落在插件扫描树里**。
#     Hermes 按目录递归收 plugin.yaml，`flute.bak.<ts>` 会作为**第二个** flute 平台
#     注册，且 `sorted()` 让它在正式目录**之后**注册 ⇒ last-writer-wins ⇒ **实际加载的
#     是备份里的旧代码**（「改了正式目录不生效」就是这么来的）。所以本版备份一律落到
#     扫描树之外，并在安装前把存量残留 `$TARGET.bak.*` **搬**过去（只搬不删、逐条打印）。
#
# 四条硬规矩
#   1) 逐文件下载 → 先全部校验哈希，再动目标目录：任一文件对不上就删掉刚下的
#      全部文件并退出 1（绝不留下半新半旧的适配器）。
#   2) 覆盖前先备份：目标目录已存在时整体复制成 $BACKUP_ROOT/flute.<时间戳>（树外）。
#   3) 不重启任何服务：装完只打印「重启网关后生效」，重启时机由人决定。
#   4) 不写死任何地址 / 实例名：BASE 与落点都由调用方/环境变量给。
#
# 退出码: 0 = 装好（或已是该版本）; 1 = 下载 / 校验 / 落盘失败; 2 = 用法错误。
set -euo pipefail

NAME="hermes"
VERSION="1.6.0"

die() { printf 'X %s\n' "$1" >&2; exit "${2:-1}"; }

BASE="${1:-${FLUTE_BASE:-}}"
BASE="${BASE%/}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODE="remote"
if [ -z "$BASE" ]; then
  if [ -f "$SCRIPT_DIR/manifest.json" ]; then
    MODE="local"                 # 开源仓里直接跑：本目录就是分发源，不联网
  else
    cat >&2 <<'USAGE'
X 缺少牧笛服务地址（BASE），且当前目录没有 manifest.json（本地模式不可用）

用法:
  curl -fsSL "$BASE/adapters/hermes/1.6.0/install.sh" | bash -s -- "$BASE"
  # 或（在克隆下来的牧笛仓里，不联网）
  bash adapters/hermes/1.6.0/install.sh
  # 或
  FLUTE_BASE="$BASE" bash install.sh

说明: 地址必须由调用方给（脚本不内置默认端点）；BASE 与下载本脚本时用的地址相同。
USAGE
    exit 2
  fi
fi

HERMES_AGENT_HOME="${HERMES_AGENT_HOME:-$HOME/.hermes/hermes-agent}"
TARGET="$HERMES_AGENT_HOME/plugins/platforms/flute"
#: 备份落点**必须在插件扫描树之外**（扫描根：`<repo>/plugins`、`$HERMES_HOME/plugins`、
#: `$PWD/.hermes/plugins`）。`$HERMES_HOME/plugins/.backups/` 同样不行 —— 点目录也会被
#: `scan_directory` 递归扫到。默认放 `$HOME/.hermes/plugin-backups/flute`。
BACKUP_ROOT="${FLUTE_BACKUP_ROOT:-$HOME/.hermes/plugin-backups/flute}"
URL="$BASE/adapters/$NAME/$VERSION"

command -v python3 >/dev/null 2>&1 || die "需要 python3（解析清单）" 2
if [ "$MODE" = "remote" ]; then
  command -v curl >/dev/null 2>&1 || die "需要 curl" 2
fi

STAGING="$(mktemp -d "${TMPDIR:-/tmp}/flute-adapter.XXXXXX")"
cleanup() { rm -rf "$STAGING"; }
trap cleanup EXIT

sha_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

# ── 0. 存量迁移：把落在**插件扫描树**里的历史备份搬出去（幂等、不删数据）──────
# 1.5.0 及更早把备份写成 `$TARGET.bak.<ts>` ⇒ `scan_directory` 会把它当第二个 flute
# 平台注册，且 last-writer-wins ⇒ 实际加载的是备份里的旧代码。搬位置是**修根因**，
# 不是清理现场：留着它就等于新装的代码永不生效。只搬不删，逐条打印，失败即停。
for stale in "$TARGET".bak.*; do
  [ -e "$stale" ] || continue
  mkdir -p "$BACKUP_ROOT" || die "创建备份目录失败: $BACKUP_ROOT"
  dest="$BACKUP_ROOT/$(basename "$stale")"
  if [ -e "$dest" ]; then
    die "历史备份搬离扫描树失败：$dest 已存在（不覆盖，请先人工处理: $stale）"
  fi
  mv "$stale" "$dest" || die "历史备份搬离扫描树失败: $stale → $dest"
  echo "-- 已搬出扫描树: $stale → $dest"
done

# ── 1. 清单 ────────────────────────────────────────────────────────────────
echo "== 牧笛适配器 $NAME $VERSION =="
if [ "$MODE" = "local" ]; then
  echo "-- 清单: $SCRIPT_DIR/manifest.json（本地模式，不联网）"
  cp "$SCRIPT_DIR/manifest.json" "$STAGING/manifest.json" \
    || die "读取本地清单失败: $SCRIPT_DIR/manifest.json"
else
  echo "-- 清单: $URL/manifest.json"
  curl -fsSL "$URL/manifest.json" -o "$STAGING/manifest.json" \
    || die "下载清单失败: $URL/manifest.json"
fi

# 输出形如:  VERSION<TAB>1.5.0 / FILE<TAB><sha256><TAB><文件名>
MANIFEST_TSV="$(python3 -c '
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        manifest = json.load(handle)
except Exception as exc:                      # 清单坏了不猜，直接失败
    sys.exit("manifest unreadable: %s" % exc)
files = manifest.get("files")
if not isinstance(files, dict) or not files:
    sys.exit("manifest has no files")
print("VERSION\t%s" % manifest.get("version", ""))
for filename, digest in files.items():
    print("FILE\t%s\t%s" % (digest, filename))
' "$STAGING/manifest.json")" || { rm -f "$STAGING/manifest.json"; die "清单解析失败"; }

MANIFEST_VERSION=""
FILES=""
while IFS=$'\t' read -r tag first second; do
  case "$tag" in
    VERSION) MANIFEST_VERSION="$first" ;;
    FILE)
      case "$second" in
        */*|*..*|"") die "清单里有不安全的文件名: $second" ;;
      esac
      case "$first" in
        *[!0-9a-f]*|"") die "清单里 $second 的 sha256 形状不对" ;;
      esac
      [ "${#first}" -eq 64 ] || die "清单里 $second 的 sha256 长度不对"
      FILES="$FILES$first  $second
"
      ;;
  esac
done <<< "$MANIFEST_TSV"

[ "$MANIFEST_VERSION" = "$VERSION" ] \
  || die "清单版本 $MANIFEST_VERSION 与本次安装的 $VERSION 不一致"
[ -n "$FILES" ] || die "清单里没有可安装的文件"

# ── 2. 逐文件下载（全部下好再校验；不下载不落盘到目标目录）──────────────────
DOWNLOADED=0
while IFS=$'\t' read -r tag digest filename; do
  [ "$tag" = "FILE" ] || continue
  if [ "$MODE" = "local" ]; then
    echo "-- 复制: $filename"
    cp "$SCRIPT_DIR/$filename" "$STAGING/$filename" \
      || die "读取本地文件失败: $SCRIPT_DIR/$filename"
  else
    echo "-- 下载: $filename"
    curl -fsSL "$URL/$filename" -o "$STAGING/$filename" \
      || die "下载失败: $URL/$filename（已删掉本次全部临时文件，目标目录未改动）"
  fi
  DOWNLOADED=$((DOWNLOADED + 1))
done <<< "$MANIFEST_TSV"

printf '%s' "$FILES" > "$STAGING/SHA256SUMS"

# ── 3. 哈希校验（对不上 ⇒ 删临时文件 + 退出 1；目标目录仍未被碰过）─────────
echo "-- 校验 sha256（$DOWNLOADED 个文件）"
VERIFY_OUT=""
if command -v sha256sum >/dev/null 2>&1; then
  VERIFY_OUT="$(cd "$STAGING" && sha256sum -c SHA256SUMS 2>&1)" || {
    printf '%s\n' "$VERIFY_OUT" | sed 's/^/   /' >&2
    die "哈希校验未通过：适配器文件与清单不符（可能下载被截断/被改动）"
  }
elif command -v shasum >/dev/null 2>&1; then
  VERIFY_OUT="$(cd "$STAGING" && shasum -a 256 -c SHA256SUMS 2>&1)" || {
    printf '%s\n' "$VERIFY_OUT" | sed 's/^/   /' >&2
    die "哈希校验未通过：适配器文件与清单不符（可能下载被截断/被改动）"
  }
else
  die "需要 sha256sum 或 shasum 做哈希校验"
fi

# ── 4. 与目标目录比对：哪些文件真的需要换 ─────────────────────────────────
PENDING=""
PENDING_COUNT=0
while IFS=$'\t' read -r tag digest filename; do
  [ "$tag" = "FILE" ] || continue
  if [ -f "$TARGET/$filename" ] && [ "$(sha_of "$TARGET/$filename")" = "$digest" ]; then
    continue
  fi
  PENDING="$PENDING$filename
"
  PENDING_COUNT=$((PENDING_COUNT + 1))
done <<< "$MANIFEST_TSV"

if [ "$PENDING_COUNT" -eq 0 ]; then
  echo "OK 目标目录已是 $NAME $VERSION（文件哈希全部一致），未改动任何文件"
  echo "   落点: $TARGET"
  echo "   生效: 重启网关后生效（本脚本不重启任何服务）"
  exit 0
fi

# ── 5. 备份 + 落盘 ────────────────────────────────────────────────────────
BACKUP=""
if [ -d "$TARGET" ]; then
  # 备份落**扫描树之外**（见文件头「备份落点」）：`$TARGET.bak.*` 会被 Hermes
  # 当成第二个 flute 插件，且 last-writer-wins ⇒ 新代码永不生效。
  mkdir -p "$BACKUP_ROOT" || die "创建备份目录失败: $BACKUP_ROOT"
  BACKUP="$BACKUP_ROOT/$(basename "$TARGET").$(date +%Y%m%d%H%M%S)"
  [ -e "$BACKUP" ] && die "备份目标已存在（同一秒重跑？）: $BACKUP"
  cp -a "$TARGET" "$BACKUP" || die "备份现有目录失败: $TARGET"
  echo "-- 已备份: $BACKUP"
else
  mkdir -p "$TARGET" || die "创建目标目录失败: $TARGET"
fi

while IFS= read -r filename; do
  [ -n "$filename" ] || continue
  install -m 0644 "$STAGING/$filename" "$TARGET/$filename" \
    || die "写入失败: $TARGET/$filename（备份在 $BACKUP）"
done <<< "$PENDING"

echo "OK 已安装 $NAME $VERSION（更新 $PENDING_COUNT 个文件）"
echo "   落点: $TARGET"
[ -n "$BACKUP" ] && echo "   回滚: rm -rf '$TARGET' && cp -a '$BACKUP' '$TARGET'"
echo "   备份目录: $BACKUP_ROOT（插件扫描树之外）"

# ── 6. 落盘后自检：扫描树里**不许**再出现 flute.bak.*（否则迁移漏了/被别的东西重建）──
LEFTOVER="$(ls -d "$TARGET".bak.* 2>/dev/null || true)"
if [ -n "$LEFTOVER" ]; then
  printf 'W 警告: 插件扫描树里仍有备份残留，Hermes 可能加载到旧代码（last-writer-wins）:\n' >&2
  printf '%s\n' "$LEFTOVER" | sed 's/^/     /' >&2
  printf '   处理: 把它们移出扫描树（mv 到 %s）\n' "$BACKUP_ROOT" >&2
  exit 1
fi

echo "   生效: 重启网关后生效（本脚本不重启任何服务）"
