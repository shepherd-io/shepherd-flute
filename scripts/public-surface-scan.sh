#!/usr/bin/env bash
# public-surface-scan.sh — 公开面自写扫描（整棵 tracked 树；公开仓 CI + 本地预检）
#
# 为什么需要第二道（与 prepush-redline-check.sh 的分工）:
#   ① prepush 门禁是**推送语义** —— 范围 = 未推送提交 + 未提交工作区。
#      于是它**看不到已推送的存量**；而公开仓最危险的恰恰是存量
#      （本仓公开前实测：存量里唯一命中的就是看板卡号形态 —— server.py 8 处
#       + 测试 1 处，全部躺在已推送提交里，默认/--all 范围都扫不到）。
#   ② prepush 的私有层外置、不入仓（.gitignore 明确排除）⇒ 公开 CI 里只剩通用层。
#   本脚本补足这两块：对**整棵 tracked 树**逐行扫描，判据全部是可公开写在这里的
#   形态（卡号 / 家目录绝对路径 / 内部文档链接 / 密钥 / 调试残留 / .bak 文件），
#   与私有词表无关，故可在公开 CI 裸跑，也可当本地预检。
#
# 判据写法纪律（判据本身不得自命中）:
#   · 卡号判据写 `t_` + 8 位十六进制，**不写死具体卡号**：字面量里 `t_` 后紧跟 `[`，
#     不构成 8 位十六进制 ⇒ 本文件自扫零命中（与私有词表同一套写法）。
#   · 调试残留写 `[-]dbg` / `\[[d]bg\]`：用字符类打散，避免「判据命中判据自身」。
#
# 与 prepush 门禁同一条纪律: `扫描行数: 0` ⇒ 退出码 2
#   （空扫描的绿是**空转的绿**，不得当作「已通过」的证据）。
#
# 退出码: 0 = 零命中（且扫描行数 > 0）; 1 = 命中; 2 = 用法/环境错误，或扫描 0 行
#
# 用法: bash scripts/public-surface-scan.sh [repo-path]

set -uo pipefail

REPO="${1:-.}"
cd "$REPO" 2>/dev/null || { echo "X 目录不存在: $REPO" >&2; exit 2; }
git rev-parse --is-inside-work-tree >/dev/null 2>&1 || { echo "X 不是 git 仓库: $REPO" >&2; exit 2; }

MAX_BYTES="${PUBLIC_SCAN_MAX_BYTES:-1048576}"   # 单文件读取上限（默认 1 MiB）

# ── 判据表 ───────────────────────────────────────────────────────────────
PAT_LABELS=(); PAT_RES=()
add_pat() { PAT_LABELS+=("$1"); PAT_RES+=("$2"); }
add_pat '看板卡号形态'   '\bt_[0-9a-f]{8}\b'
add_pat '家目录绝对路径' '/home/[a-z_][a-zA-Z0-9._-]*/|/Users/[A-Za-z0-9._-]+/'
add_pat '内部文档链接'   'feishu\.cn/docx|larkoffice\.com'
add_pat '硬编码密钥'     'sk-[a-zA-Z0-9]{16,}|AKIA[0-9A-Z]{16}|BEGIN [A-Z ]*PRIVATE KEY'
add_pat '调试残留'       '[-]dbg|\[[d]bg\]'

# 行内豁免标记（与 prepush-redline-check.sh 同一约定: 行尾或 HTML 注释）
#   用途仅限「规则/规范文本中展示违规样本」，不得用于真实违规内容。
#   豁免不静默 —— 命中行被豁免时输出计数，便于审计。
RE_IGNORE='<!--[[:space:]]*redline-ignore[[:space:]]*-->|#[[:space:]]*redline-ignore\b'

# ── 枚举: tracked + 未跟踪但未忽略（本地预检要能扫到刚落盘的新文件）────────
list_files() { git ls-files -z --cached --others --exclude-standard; }

STREAM="$(mktemp)"
trap 'rm -f "$STREAM"' EXIT

nfiles=0; nskip=0
while IFS= read -r -d '' f; do
  [ -f "$f" ] || continue
  size=$(wc -c < "$f" 2>/dev/null || printf '0')
  if [ "${size:-0}" -gt "$MAX_BYTES" ]; then
    printf '[!] 跳过超大文件（%s 字节 > %s）: %s\n' "$size" "$MAX_BYTES" "$f" >&2
    nskip=$((nskip + 1)); continue
  fi
  nfiles=$((nfiles + 1))
  awk -v f="$f" '{ printf "%s:%d: %s\n", f, NR, $0 }' "$f"
done < <(list_files) > "$STREAM"

TOTAL=$(awk 'END { print NR + 0 }' "$STREAM")

echo "=== 公开面自写扫描（整棵 tracked 树） ==="
echo "仓库: $(git rev-parse --show-toplevel)"
echo "扫描文件: ${nfiles} 个（跳过超大 ${nskip} 个）"
echo

hit=0; WAIVED=0
for i in "${!PAT_LABELS[@]}"; do
  label="${PAT_LABELS[$i]}"; re="${PAT_RES[$i]}"
  m=$(grep -E "$re" "$STREAM" || true)
  if [ -z "$m" ]; then
    echo "  [ok] ${label} 零命中"
    continue
  fi
  w=$(printf '%s\n' "$m" | grep -cE "$RE_IGNORE" || true)
  k=$(printf '%s\n' "$m" | grep -vE "$RE_IGNORE" || true)
  [ "${w:-0}" -gt 0 ] && WAIVED=$((WAIVED + w))
  if [ -z "$k" ]; then
    echo "  [ok] ${label} 零命中（豁免 ${w} 行，已跳过）"
    continue
  fi
  echo "  [X] ${label} 命中:"
  printf '%s\n' "$k" | head -20 | sed 's/^/      /'
  [ "${w:-0}" -gt 0 ] && echo "      （另有 ${w} 行被 redline-ignore 豁免，已跳过）"
  hit=1
done

bak=$(git ls-files | grep -E '[.]bak$' || true)
if [ -n "$bak" ]; then
  echo "  [X] 备份文件 命中（.bak 不入仓、不得推送）:"
  printf '%s\n' "$bak" | head -10 | sed 's/^/      /'
  hit=1
else
  echo "  [ok] 备份文件 零命中"
fi

echo
echo "扫描行数: ${TOTAL}"

if [ "$hit" -ne 0 ]; then
  echo "=== 结论: 公开面发现红线 -> 修掉再提交（去内部编号、保留语义）==="
  exit 1
fi
if [ "$TOTAL" -eq 0 ]; then
  echo "=== 结论: 无待扫内容（扫描 0 行）—— 不得作为「已通过」的证据 ==="
  exit 2
fi
echo "=== 结论: 公开面零命中 ✅ (扫描行数=${TOTAL}, 豁免 ${WAIVED} 行（已跳过）) ==="
exit 0
