#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════════
#  牧笛（shepherd-flute）升级 · Upgrade an existing install
#
#  装过之后再更新，不要重跑 install.sh —— 它复用既有检出、不拉代码。
#  升级：拉快进 → requirements.txt 变了才装 → 重启 → 探活。
#
#  用法:
#    bash scripts/upgrade.sh --check        # 只看落后多少
#    bash scripts/upgrade.sh                # 拉代码 + 依赖 + 重启
#    bash scripts/upgrade.sh --no-restart
#    bash scripts/upgrade.sh --dry-run
#
#  纪律:
#    · 工作区不干净 ⇒ 拒绝
#    · 只做 --ff-only，分叉就停
#    · 只 try-restart 已在跑的单元
#    · 数据库迁移不在这里做：升级后按 docs 里的迁移说明单独跑
# ═══════════════════════════════════════════════════════════════════
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHECK=0
DRY_RUN=0
RESTART=1
UNIT="shepherd-flute.service"
HEALTH=""

while [ $# -gt 0 ]; do
  case "$1" in
    --dir)        DIR="${2:?--dir 需要值}"; shift 2 ;;
    --unit)       UNIT="${2:?--unit 需要值}"; shift 2 ;;
    --health)     HEALTH="${2:?--health 需要值}"; shift 2 ;;
    --check)      CHECK=1; shift ;;
    --dry-run)    DRY_RUN=1; shift ;;
    --no-restart) RESTART=0; shift ;;
    -h|--help)    sed -n '2,21p' "$0" | sed 's/^#  \{0,2\}//'; exit 0 ;;
    *) printf '未知参数: %s（-h 看用法）\n' "$1" >&2; exit 2 ;;
  esac
done

say()  { printf '%s\n' "$*"; }
step() { printf '\n▸ %s\n' "$*"; }
die()  { printf '⛔ %s\n' "$*" >&2; exit 1; }

[ -d "$DIR/.git" ] || die "$DIR 不是 git 检出（用 --dir 指到牧笛的落点）"
cd "$DIR"

if [ -n "$(git status --porcelain)" ]; then
  die "工作区有未提交改动 —— 先自己收好：
$(git status --short | head -10)"
fi

BRANCH="$(git rev-parse --abbrev-ref HEAD)"
[ "$BRANCH" = "main" ] || die "当前不在 main（$BRANCH）"

OLD="$(git rev-parse HEAD)"
say "仓库: $DIR"
say "当前: $OLD ($(git log -1 --format=%s | cut -c1-50))"

step "取回 origin/main"
if [ "$DRY_RUN" -eq 1 ]; then
  say "  （dry-run）git fetch --quiet origin main"
else
  git fetch --quiet origin main || die "取不回来（网络 / 权限）—— 没动本地任何东西"
fi
TARGET="$(git rev-parse origin/main)"
BEHIND="$(git rev-list --count "$OLD..$TARGET")"

if [ "$BEHIND" -eq 0 ]; then
  say "✅ 已是最新（$OLD）"
  exit 0
fi

step "落后 $BEHIND 个提交"
git log --oneline --no-decorate "$OLD..$TARGET" | head -20 | sed 's/^/  /'
[ "$BEHIND" -le 20 ] || say "  … 另有 $((BEHIND - 20)) 个"

if [ "$CHECK" -eq 1 ]; then
  say ""
  say "（--check：只看不动）"
  exit 0
fi

git merge-base --is-ancestor "$OLD" "$TARGET" || die "本地有分叉提交 —— 先自己 rebase/merge"

DEPS_CHANGED=0
git diff --name-only "$OLD" "$TARGET" | grep -qx "requirements.txt" && DEPS_CHANGED=1

step "快进到 $TARGET"
if [ "$DRY_RUN" -eq 1 ]; then
  say "  （dry-run）git merge --ff-only $TARGET"
else
  git merge --ff-only --quiet "$TARGET" || die "快进失败 —— HEAD 仍在 $OLD"
fi

if [ "$DEPS_CHANGED" -eq 1 ]; then
  step "requirements.txt 变了 ⇒ 同步依赖"
  if [ "$DRY_RUN" -eq 1 ]; then
    say "  （dry-run）uv pip install --python .venv/bin/python -r requirements.txt"
  elif command -v uv >/dev/null 2>&1; then
    uv pip install --quiet --python .venv/bin/python -r requirements.txt \
      || die "依赖安装失败 —— 代码已更新、依赖没对齐，先别重启"
  elif [ -x .venv/bin/pip ]; then
    .venv/bin/pip install --quiet -r requirements.txt || die "依赖安装失败"
  else
    die "requirements.txt 变了但既没有 uv 也没有 .venv/bin/pip"
  fi
else
  say "  requirements.txt 没变 ⇒ 不重装依赖"
fi

if [ "$RESTART" -eq 0 ]; then
  step "跳过重启（--no-restart）"
  say "  自己来：systemctl --user try-restart $UNIT"
  exit 0
fi

step "重启 $UNIT"
if ! systemctl --user is-active --quiet "$UNIT"; then
  say "  · $UNIT 未在运行 ⇒ 不动（要启用请走 install.sh）"
else
  if [ "$DRY_RUN" -eq 1 ]; then
    say "  （dry-run）systemctl --user try-restart $UNIT"
  else
    systemctl --user try-restart "$UNIT" || die "重启失败 —— 回滚见下"
  fi
fi

step "验收"
if [ -n "$HEALTH" ]; then
  if [ "$DRY_RUN" -eq 1 ]; then
    say "  （dry-run）curl -fsS $HEALTH"
  else
    sleep 2
    curl -fsS -m 10 "$HEALTH" >/dev/null && say "  ✓ $HEALTH 可达" || say "  ✗ $HEALTH 探活失败（看 journalctl --user -u $UNIT -n 50）"
  fi
else
  systemctl --user is-active --quiet "$UNIT" && say "  ✓ $UNIT active" || say "  ✗ $UNIT 不是 active"
fi

say ""
say "升级完成: $OLD → $(git rev-parse --short HEAD)"
say "回滚：git -C $DIR reset --hard $OLD && systemctl --user try-restart $UNIT"
