#!/usr/bin/env bash
# scripts/bundle/build.sh —— 构建牧笛的**内置运行时包**（bundle）
#
# 设计：牧羊人仓 docs/design/bundled-runtime.md（第八节：牧笛复用牧羊人的解释器）
#   bundle = `shepherd-flute-bundle-<版本>-linux-x64.tar.zst`，内含
#     manifest.json      bundle 元信息（schema / 版本 / target / built_at / sizes / 摘要）
#     facts.json         包清单（schema / packages.uv / packages.python / env）
#     requirements.txt   运行期依赖（本仓 requirements.txt 的副本，离线解析用）
#     dist/*.tar.gz      **上游原始**压缩包（来源可审：sha256 与上游一致）
#     uv-cache/          预热的 uv cache（没有它 `uv pip install --offline` 仍会想联网）
#
# 三条纪律
#   1) **单一真源**：Python / uv 的版本与摘要只从 `scripts/install.sh` 的 pin 块读，
#      依赖只从 `requirements.txt` 读 —— 本脚本**不写第二份**。
#   2) **摘要只信 sha256**：上游产物落地前一律校验；facts.json 声明的是**原始压缩包**的
#      摘要，安装器解压前再核一遍（双层摘要）。
#   3) **可挂 CI**：`--check-drift` 用 bundle 里的解释器 + cache 做一次 `--offline` 依赖
#      解析（改了依赖没重建 bundle ⇒ 红），不下载、不打包。
#
# 用法
#   bash scripts/bundle/build.sh                    # 完整构建（下载 → 校验 → 预热 cache → 打包）
#   bash scripts/bundle/build.sh --pin              # 构建后把摘要写进 scripts/bundle/bundle.sha256
#   bash scripts/bundle/build.sh --check-drift      # 只查漂移（CI 用；不下载、不打包）
#   bash scripts/bundle/build.sh --seed DIR         # 从 DIR 复用**已校验过**的上游产物（离线构建）
#   bash scripts/bundle/build.sh --out dist --work .bundle-cache
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
INSTALL_SH="$REPO_ROOT/scripts/install.sh"
REQ_FILE="$REPO_ROOT/requirements.txt"
PIN_FILE="$SCRIPT_DIR/bundle.sha256"

OUT_DIR="$REPO_ROOT/dist"
WORK_DIR="$REPO_ROOT/.bundle-cache"
SEED_DIR=""
MODE="build"          # build | drift
DO_PIN=0

while [ $# -gt 0 ]; do
  case "$1" in
    --out)          OUT_DIR="${2:-}"; shift 2 ;;
    --work)         WORK_DIR="${2:-}"; shift 2 ;;
    --seed)         SEED_DIR="${2:-}"; shift 2 ;;
    --check-drift)  MODE="drift"; shift ;;
    --pin)          DO_PIN=1; shift ;;
    -h|--help)      sed -n '2,32p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) printf '未知参数: %s（-h 看用法）\n' "$1" >&2; exit 2 ;;
  esac
done

die() { printf '⛔ %s\n' "$1" >&2; exit "${2:-1}"; }
say() { printf '%s\n' "$*"; }

# ── pin 读取（从 install.sh 的 pin 块；单一真源）──────────────────────────
pin() {  # <变量名>
  local k="$1" v=""
  [ -f "$INSTALL_SH" ] || die "找不到 $INSTALL_SH"
  v="$(awk -F'"' -v key="$k" '$0 ~ ("^" key "=") { print $2; exit }' "$INSTALL_SH")"
  [ -n "$v" ] || die "install.sh 的 pin 块里没有 ${k}=…（pin 的唯一真源在那边）"
  printf '%s' "$v"
}

PY_VERSION="$(pin PY_PIN_VERSION)"
PY_RELEASE="$(pin PY_PIN_RELEASE)"
PY_TARBALL="$(pin PY_PIN_TARBALL)"
PY_SHA="$(pin PY_PIN_SHA256)"
PY_ENTRY="$(pin PY_ENTRY)"
UV_VERSION="$(pin UV_PIN_VERSION)"
UV_ENTRY="$(pin UV_ENTRY)"
BUNDLE_TARGET="$(pin BUNDLE_TARGET)"
BUNDLE_UPS_TARGET="$(pin BUNDLE_UPSTREAM_TARGET)"

# 上游 release 的下载文件名 ≠ bundle 里的落盘文件名（落盘带版本号，便于人工审；摘要不变）
UV_URL_NAME="uv-${BUNDLE_UPS_TARGET}.tar.gz"
UV_TARBALL="uv-${UV_VERSION}-${BUNDLE_UPS_TARGET}.tar.gz"
PY_URL="https://github.com/astral-sh/python-build-standalone/releases/download/${PY_RELEASE}/${PY_TARBALL}"
UV_URL="https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/${UV_URL_NAME}"
# uv 的 pin 表是「本机 <os>-<arch> → sha256」，构建机必须是 linux-x86_64
#（表里第一条 UV_PIN_SHA256= 是清空赋值的空串，这里只取**真值**那条）
UV_SHA_LINUX_X86_64="$(awk -F'"' '/UV_PIN_SHA256="[0-9a-f]+"/ { print $2; exit }' "$INSTALL_SH")"
[ -n "$UV_SHA_LINUX_X86_64" ] || die "install.sh 的 uv pin 表里读不到 linux-x86_64 的 sha256"

FLUTE_VERSION="$(awk -F'"' '/^FLUTE_VERSION=/ { print $2; exit }' "$INSTALL_SH" 2>/dev/null || true)"
[ -n "$FLUTE_VERSION" ] || FLUTE_VERSION="0.2.0"
BUNDLE_VERSION="$(awk -F'"' '/^FLUTE_BUNDLE_VERSION=/ { print $2; exit }' "$INSTALL_SH" 2>/dev/null || true)"
[ -n "$BUNDLE_VERSION" ] || BUNDLE_VERSION="$FLUTE_VERSION"

command -v python3 >/dev/null 2>&1 || die "构建需要 python3（生成 manifest/facts 的 JSON）"
command -v sha256sum >/dev/null 2>&1 || die "构建需要 sha256sum（摘要闸门）"
command -v tar >/dev/null 2>&1 || die "构建需要 tar"
command -v zstd >/dev/null 2>&1 || die "构建需要 zstd（bundle 是 .tar.zst）—— apt install zstd"
[ -f "$REQ_FILE" ] || die "找不到 $REQ_FILE（依赖的唯一真源）"

bundle_name() { printf 'shepherd-flute-bundle-%s-%s.tar.zst' "$BUNDLE_VERSION" "$BUNDLE_TARGET"; }

# ── 下载 + 校验 ──────────────────────────────────────────────────────────
fetch_verified() {  # <url> <out> <sha256> <标签>
  local url="$1" out="$2" want="$3" label="$4" got="" seed=""
  mkdir -p "$(dirname -- "$out")"
  if [ -f "$out" ]; then
    got="$(sha256sum "$out" | cut -d' ' -f1)"
    if [ "$got" = "$want" ]; then
      say "✓ ${label}：复用已下载产物（sha256 ${got:0:12}…）"
      return 0
    fi
    say "  ${label}：本地产物摘要不符（${got:0:12}… ≠ ${want:0:12}…）⇒ 重新取"
    rm -f "$out"
  fi
  if [ -n "$SEED_DIR" ] && [ -f "$SEED_DIR/$(basename -- "$out")" ]; then
    seed="$SEED_DIR/$(basename -- "$out")"
    got="$(sha256sum "$seed" | cut -d' ' -f1)"
    if [ "$got" = "$want" ]; then
      cp -f "$seed" "$out"
      say "✓ ${label}：从 --seed 复用（sha256 ${got:0:12}…）"
      return 0
    fi
    say "  ${label}：--seed 里的产物摘要不符（${got:0:12}…）⇒ 忽略，走下载"
  fi
  say "↓ ${label}：$url"
  if ! curl -LsSf "$url" -o "$out.part"; then
    rm -f "$out.part"
    die "${label} 下载失败：$url" 1
  fi
  got="$(sha256sum "$out.part" | cut -d' ' -f1)"
  if [ "$got" != "$want" ]; then
    rm -f "$out.part"
    die "${label} 摘要不符：期望 $want，实得 $got（传输截断 / 上游产物变了）" 1
  fi
  mv -f "$out.part" "$out"
  say "✓ ${label}：sha256 校验通过（$(du -h "$out" | cut -f1)）"
}

json_facts() {  # <out>
  python3 - "$1" "$BUNDLE_TARGET" "$BUNDLE_UPS_TARGET" "$PY_VERSION" "$PY_ENTRY" "$PY_TARBALL" \
    "$PY_SHA" "$UV_VERSION" "$UV_ENTRY" "$UV_TARBALL" "$UV_SHA_LINUX_X86_64" <<'PY'
import json, sys
(out, target, ups, pyver, pyentry, pytar, pysha,
 uvver, uventry, uvtar, uvsha) = sys.argv[1:12]
facts = {
    "schema": 2,
    "target": target,
    "upstream_target": ups,
    # env：安装器按它把离线依赖挂到实例目录（相对 $FLUTE_HOME/tools/）
    "env": {"UV_CACHE_DIR": "uv-cache", "UV_OFFLINE": "1"},
    "packages": {
        "uv": {"version": uvver, "target": ups, "entry": uventry, "bin": "uv",
               "artifacts": {uvtar: uvsha}, "digest": f"sha256:{uvsha}"},
        "python": {"version": pyver, "target": ups, "entry": pyentry, "bin": "bin/python3",
                   "artifacts": {pytar: pysha}, "digest": f"sha256:{pysha}"},
    },
}
with open(out, "w", encoding="utf-8") as fh:
    json.dump(facts, fh, indent=2, ensure_ascii=False)
    fh.write("\n")
PY
}

json_manifest() {  # <out> <bundle_bytes> <dist_bytes> <cache_bytes> <tools_bytes> <req_count>
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$BUNDLE_VERSION" "$BUNDLE_TARGET" \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$PY_VERSION" "$PY_ENTRY" "$PY_TARBALL" "$PY_SHA" \
    "$UV_VERSION" "$UV_ENTRY" "$UV_TARBALL" "$UV_SHA_LINUX_X86_64" <<'PY'
import json, sys
(out, bundle_bytes, dist_bytes, cache_bytes, tools_bytes, req_count,
 ver, target, built_at, pyver, pyentry, pytar, pysha,
 uvver, uventry, uvtar, uvsha) = sys.argv[1:18]
manifest = {
    "schema": 2,
    "flute_version": ver,
    "target": target,
    "built_at": built_at,
    "python": {"version": pyver, "entry": pyentry, "artifact": pytar, "sha256": pysha},
    "uv": {"version": uvver, "entry": uventry, "artifact": uvtar, "sha256": uvsha},
    "requirements": {"file": "requirements.txt", "count": int(req_count)},
    "sizes": {"bundle_bytes": int(bundle_bytes), "dist_bytes": int(dist_bytes),
              "uv_cache_bytes": int(cache_bytes), "tools_bytes": int(tools_bytes)},
}
with open(out, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, indent=2, ensure_ascii=False)
    fh.write("\n")
PY
}

req_count() { grep -cE '^[A-Za-z0-9]' "$REQ_FILE" || true; }
dir_bytes() { du -sb "$1" 2>/dev/null | cut -f1; }

# ── 漂移闸门：bundle 里的 cache 必须能**离线**满足 requirements.txt ─────────
check_drift() {  # <bundle_dir_or_extracted>
  local root="$1" py="" uv="" rc=0 tmp=""
  say "── 漂移检查（requirements.txt ↔ bundle 的 uv-cache，--offline 解析）"
  py="$root/dist/$PY_TARBALL"
  uv="$(ls -1 "$root"/dist/uv-*.tar.gz 2>/dev/null | head -n 1 || true)"
  [ -f "$py" ] || { say "✗ bundle 里没有 Python 产物：$py"; return 1; }
  [ -n "$uv" ] || { say "✗ bundle 里没有 uv 产物"; return 1; }
  [ -d "$root/uv-cache" ] || { say "✗ bundle 里没有 uv-cache（离线解析不可能）"; return 1; }
  tmp="$(mktemp -d)"
  tar -xzf "$py" -C "$tmp" --strip-components=1 || { rm -rf "$tmp"; say "✗ Python 产物解不开"; return 1; }
  mkdir -p "$tmp/uvdir" "$tmp/target"
  tar -xzf "$uv" -C "$tmp/uvdir" --strip-components=1 || { rm -rf "$tmp"; say "✗ uv 产物解不开"; return 1; }
  if ! UV_CACHE_DIR="$root/uv-cache" UV_OFFLINE=1 "$tmp/uvdir/uv" pip install --quiet --offline \
      --python "$tmp/bin/python3" --target "$tmp/target" -r "$REQ_FILE" >>"$tmp/drift.log" 2>&1; then
    say "✗ 离线解析失败：cache 不满足 requirements.txt（改了依赖没重建 bundle ⇒ 这里必须红）"
    sed -n '1,20p' "$tmp/drift.log" | sed 's/^/    /'
    rc=1
  fi
  rm -rf "$tmp"
  if [ "$rc" -eq 0 ]; then say "✓ 无漂移：$REQ_FILE 可在 bundle 的 cache 下离线解析（$(req_count) 个顶层依赖）"; fi
  return "$rc"
}

say "🐑 牧笛内置运行时 bundle · 构建"
say "   pin：Python ${PY_VERSION}（${PY_RELEASE}）· uv ${UV_VERSION} · target ${BUNDLE_TARGET}"
say "   仓库：$REPO_ROOT"
say ""

mkdir -p "$WORK_DIR" "$OUT_DIR"

if [ "$MODE" = "drift" ]; then
  # 优先用已解开的 bundle 工作树；否则从 dist/ 里的 bundle 解出来查
  if [ -d "$WORK_DIR/bundle" ]; then
    check_drift "$WORK_DIR/bundle"
    exit $?
  fi
  _b="$OUT_DIR/$(bundle_name)"
  [ -f "$_b" ] || die "找不到可检查的 bundle：$WORK_DIR/bundle 与 $_b 都不存在" 1
  _t="$(mktemp -d)"
  ( cd "$_t" && zstd -dc -- "$_b" | tar -xf - ) || { rm -rf "$_t"; die "解不开 $_b" 1; }
  rc=0
  check_drift "$_t" || rc=$?
  rm -rf "$_t"
  exit "$rc"
fi

# 1) 上游产物（下载 + sha256）
UV_BIN_DIR="$WORK_DIR/uv-${UV_VERSION}"
fetch_verified "$UV_URL" "$WORK_DIR/$UV_URL_NAME" "$UV_SHA_LINUX_X86_64" "uv ${UV_VERSION} 产物"
fetch_verified "$PY_URL" "$WORK_DIR/$PY_TARBALL" "$PY_SHA" "Python ${PY_VERSION} 产物"

rm -rf "$UV_BIN_DIR"
mkdir -p "$UV_BIN_DIR"
tar -xzf "$WORK_DIR/$UV_URL_NAME" -C "$UV_BIN_DIR" --strip-components=1
[ -x "$UV_BIN_DIR/uv" ] || die "解出来的 uv 不可执行：$UV_BIN_DIR/uv"

# 2) 组装 bundle 工作树
rm -rf "$WORK_DIR/bundle"
mkdir -p "$WORK_DIR/bundle/dist" "$WORK_DIR/bundle/uv-cache"
cp -f "$WORK_DIR/$PY_TARBALL" "$WORK_DIR/bundle/dist/$PY_TARBALL"
cp -f "$WORK_DIR/$UV_URL_NAME" "$WORK_DIR/bundle/dist/$UV_TARBALL"
cp -f "$REQ_FILE" "$WORK_DIR/bundle/requirements.txt"

# 3) 预热 uv cache（用**内置解释器**跑，保证 cache 与安装时的平台 / 解释器一致）
say ""
say "── 预热 uv cache（requirements.txt → $WORK_DIR/bundle/uv-cache）"
rm -rf "$WORK_DIR/py-${PY_VERSION}" "$WORK_DIR/warm-target"
mkdir -p "$WORK_DIR/py-${PY_VERSION}" "$WORK_DIR/warm-target"
tar -xzf "$WORK_DIR/$PY_TARBALL" -C "$WORK_DIR/py-${PY_VERSION}" --strip-components=1
PY_BIN="$WORK_DIR/py-${PY_VERSION}/bin/python3"
"$PY_BIN" -V
# --target 装到一次性目录：只为把 wheel 与解析元数据灌进 cache，装完即删
UV_CACHE_DIR="$WORK_DIR/bundle/uv-cache" "$UV_BIN_DIR/uv" pip install --quiet \
  --python "$PY_BIN" --target "$WORK_DIR/warm-target" -r "$REQ_FILE"
rm -rf "$WORK_DIR/warm-target"
say "✓ cache 预热完成（$(du -sh "$WORK_DIR/bundle/uv-cache" | cut -f1)）"

# 4) manifest / facts
json_facts "$WORK_DIR/bundle/facts.json"
TOOLS_BYTES=$(( $(dir_bytes "$WORK_DIR/py-${PY_VERSION}") + $(dir_bytes "$UV_BIN_DIR") ))
json_manifest "$WORK_DIR/bundle/manifest.json" 0 "$(dir_bytes "$WORK_DIR/bundle/dist")" \
  "$(dir_bytes "$WORK_DIR/bundle/uv-cache")" "$TOOLS_BYTES" "$(req_count)"

# 5) 打包（可复现：固定排序 / mtime / 属主）
NAME="$(bundle_name)"
say ""
say "── 打包 $NAME（zstd -19）"
( cd "$WORK_DIR/bundle" && tar -cf - --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner . ) \
  | zstd -19 -T0 -q -o "$OUT_DIR/$NAME.part"
mv -f "$OUT_DIR/$NAME.part" "$OUT_DIR/$NAME"
BUNDLE_BYTES="$(stat -c %s "$OUT_DIR/$NAME")"
BUNDLE_SHA="$(sha256sum "$OUT_DIR/$NAME" | cut -d' ' -f1)"

# 体积是**打包后**才知道的：回填 manifest 并重打一次（manifest 很小，几乎不改体积）
json_manifest "$WORK_DIR/bundle/manifest.json" "$BUNDLE_BYTES" \
  "$(dir_bytes "$WORK_DIR/bundle/dist")" "$(dir_bytes "$WORK_DIR/bundle/uv-cache")" \
  "$TOOLS_BYTES" "$(req_count)"
( cd "$WORK_DIR/bundle" && tar -cf - --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner . ) \
  | zstd -19 -T0 -q -o "$OUT_DIR/$NAME.part"
mv -f "$OUT_DIR/$NAME.part" "$OUT_DIR/$NAME"
BUNDLE_BYTES="$(stat -c %s "$OUT_DIR/$NAME")"
BUNDLE_SHA="$(sha256sum "$OUT_DIR/$NAME" | cut -d' ' -f1)"

# 边车摘要（安装器的摘要闸门取它；发布时一并上传）
printf '%s  %s\n' "$BUNDLE_SHA" "$NAME" >"$OUT_DIR/$NAME.sha256"

# 6) 自检：离线解析必须过（同一份 cache 与锁定清单）
check_drift "$WORK_DIR/bundle" || die "构建出来的 bundle 通不过离线解析 —— 不发布" 1

if [ "$DO_PIN" -eq 1 ]; then
  printf '%s\n' "$BUNDLE_SHA" >"$PIN_FILE"
  say "✓ 已回填发布 pin：$PIN_FILE（= install.sh 的 FLUTE_BUNDLE_PIN_SHA256 取值，空则取本文件）"
fi

say ""
say "✅ bundle 构建完成"
say "   产物：$OUT_DIR/$NAME（$(numfmt --to=iec "$BUNDLE_BYTES" 2>/dev/null || printf '%s B' "$BUNDLE_BYTES")）"
say "   sha256：$BUNDLE_SHA"
say "   自检：FLUTE_BUNDLE=$OUT_DIR/$NAME bash scripts/install.sh --dir <新目录> --no-enable"
