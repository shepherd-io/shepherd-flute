#!/usr/bin/env bash
# dev-preflight.sh — one gate for humans and coding agents.
#
# Modes:
#   start           checkout sanity + read order
#   commit          staged diff (redline) + optional message file
#   push            unpushed range (redline) + every unpushed commit message
#   ci              same checks as push, for CI (BASE..HEAD)
#   check-message   validate one commit message file
#
# Exit codes: 0 = pass, 1 = rule violation, 2 = usage / environment error /
# empty scan (an empty scan is NOT a pass).
#
# The redline layer uses scripts/prepush-redline-check.sh when present. When
# it is absent (small static repos), a built-in generic scan covers the same
# high-risk patterns; the private word list never lives in the repository.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="."
BASE="origin/main"
MSG_FILE=""
MODE=""
FAILED=0
REDLINE="$SCRIPT_DIR/prepush-redline-check.sh"

die() { echo "[preflight] ERROR: $*" >&2; exit 2; }
fail() { echo "[preflight] RED: $*" >&2; FAILED=1; }
note() { echo "[preflight] $*"; }

usage() {
  cat <<'EOF'
usage: bash scripts/dev-preflight.sh <start|commit|push|ci|check-message> [options]
  --root DIR       checkout to check (default: .)
  --base REF       base for push/ci (default: origin/main)
  --message FILE   message file for commit/check-message
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    start|commit|push|ci|check-message)
      [ -z "$MODE" ] || die "only one mode at a time"
      MODE="$1"; shift ;;
    --root) [ "$#" -ge 2 ] || die "--root needs a value"; ROOT="$2"; shift 2 ;;
    --base) [ "$#" -ge 2 ] || die "--base needs a value"; BASE="$2"; shift 2 ;;
    --message) [ "$#" -ge 2 ] || die "--message needs a value"; MSG_FILE="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

[ -n "$MODE" ] || die "missing mode (start|commit|push|ci|check-message)"
[ -d "$ROOT" ] || die "root not found: $ROOT"
ROOT="$(cd "$ROOT" && git rev-parse --show-toplevel 2>/dev/null)" || die "not a git checkout: $ROOT"
cd "$ROOT" || die "cannot cd to $ROOT"

check_message_file() {
  local file="$1" label="${2:-$1}" subject type bad lineno line
  [ -f "$file" ] || { fail "$label: message file not found"; return; }
  subject="$(head -n 1 "$file" | tr -d '\r')"
  [ -n "$subject" ] || { fail "$label: empty subject"; return; }
  case "$subject" in Merge\ *|Revert\ \"*) return ;; esac

  if [ "${#subject}" -gt 100 ]; then
    fail "$label: subject is ${#subject} chars (max 100)"
  fi
  if ! printf '%s' "$subject" | grep -Eq \
    '^(feat|fix|refactor|docs|chore|ci|perf|test|style|build|revert)(\([a-z0-9][a-z0-9._/-]*\))?!?: .+'; then
    fail "$label: subject must be Conventional Commits, e.g. 'fix(gateway): drop duplicate rows'"
    return
  fi
  type="$(printf '%s' "$subject" | sed -E 's/^([a-z]+).*/\1/')"
  if [ "$type" = "feat" ] && ! grep -Eq '(^|[^A-Za-z])(Closes|Fixes|Refs) #[0-9]+' "$file"; then
    fail "$label: 'feat' needs a public issue reference ('Refs #N' / 'Closes #N')"
  fi
  bad="$(grep -nE '(^|[^a-z0-9_])(t_[a-z0-9]{6,}|card_[a-z0-9]{4,}|story_[a-z0-9]{4,}|task_[a-z0-9]{6,})([^a-z0-9_]|$)' "$file" || true)"
  if [ -n "$bad" ]; then
    fail "$label: internal identifier found — use a public GitHub issue number instead:"
    printf '%s\n' "$bad" >&2
  fi
  lineno=0
  while IFS= read -r line; do
    lineno=$((lineno + 1))
    [ "$lineno" -eq 1 ] && continue
    [ -z "$line" ] && continue
    case "$line" in \#*) continue ;; esac
    [ "${#line}" -le 72 ] && continue
    case "$line" in http://*|https://*) continue ;; esac
    case "$line" in *" "*) fail "$label: body line $lineno is ${#line} chars (max 72)" ;; esac
  done <"$file"
}

scan_generic() {
  local scope="$1" base="${2:-origin/main}" diff scanned matches
  case "$scope" in
    --staged)
      diff="$(git diff --cached -U0)"
      ;;
    range)
      git rev-parse --verify "$base" >/dev/null 2>&1 || die "base ref not found: $base"
      diff="$(git diff -U0 "$base..HEAD")"
      ;;
    *)
      die "generic scanner does not support scope: $scope"
      ;;
  esac
  scanned="$(printf '%s\n' "$diff" | wc -l | tr -d ' ')"
  if [ "$scanned" -eq 0 ]; then
    die "empty scan — nothing to check (not a pass)"
  fi
  matches="$(printf '%s\n' "$diff" | grep -v 'redline-ignore' | grep -En \
    '(sk-[A-Za-z0-9_-]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN (RSA |OPENSSH |EC |DSA |PGP )?PRIVATE KEY-----|/home/[A-Za-z0-9._-]+|/Users/[A-Za-z0-9._-]+|t_[0-9a-f]{8}|(oc|ou|on)_[0-9a-f]{20,}|cli_[a-z0-9]{16,}|starflow|tunan|tianshu|shiguang|ziyou|design-sheep)' || true)"  # redline-ignore
  if [ -n "$matches" ]; then
    fail "generic redline hit(s):"
    printf '%s\n' "$matches" >&2
  fi
}

run_redline() {
  local arg="$1" rc
  if [ -x "$REDLINE" ]; then
    if [ "$arg" = "--staged" ]; then
      bash "$REDLINE" --staged "$ROOT"
    else
      bash "$REDLINE" "$ROOT" "$arg"
    fi
  else
    if [ "$arg" = "--staged" ]; then
      scan_generic --staged
    else
      scan_generic range "$arg"
    fi
  fi
  rc=$?
  case "$rc" in
    0) ;;
    1) FAILED=1 ;;
    *) exit "$rc" ;;
  esac
}

mode_start() {
  local f
  for f in AGENTS.md CONTRIBUTING.md README.md; do
    [ -f "$f" ] || fail "missing $f — this is not a Shepherd contribution checkout"
  done
  note "read order: AGENTS.md → CONTRIBUTING.md → README.md"
  note "repo: $ROOT"
  if [ -x "$REDLINE" ]; then
    note "redline layer: scripts/prepush-redline-check.sh"
  else
    note "redline layer: built-in generic scanner (no private lexicon)"
  fi
}

mode_commit() {
  run_redline --staged
  if [ -n "$MSG_FILE" ]; then
    check_message_file "$MSG_FILE"
  else
    note "no --message file; message rules are checked at push/CI"
  fi
}

mode_range() {
  local commits c tmp subject
  git rev-parse --verify "$BASE" >/dev/null 2>&1 || die "base ref not found: $BASE"
  run_redline "$BASE"
  commits="$(git rev-list "$BASE..HEAD" 2>/dev/null)" || die "cannot list $BASE..HEAD"
  [ -n "$commits" ] || die "no commits in $BASE..HEAD — empty scan is not a pass"
  tmp="$(mktemp)" || die "mktemp failed"
  trap 'rm -f "${tmp:-}"' EXIT
  for c in $commits; do
    git log -1 --format=%B "$c" >"$tmp" || die "cannot read commit $c"
    subject="$(head -n 1 "$tmp" | tr -d '\r')"
    case "$subject" in Merge\ *) continue ;; esac
    check_message_file "$tmp" "$(printf '%s' "$c" | cut -c1-12)"
  done
}

case "$MODE" in
  start) mode_start ;;
  commit) mode_commit ;;
  push|ci) mode_range ;;
  check-message)
    [ -n "$MSG_FILE" ] || die "check-message needs --message FILE"
    check_message_file "$MSG_FILE"
    ;;
esac

if [ "$FAILED" -ne 0 ]; then
  echo "[preflight] FAILED — fix the items above before commit/push." >&2
  exit 1
fi
echo "[preflight] OK"
