#!/usr/bin/env bash
# sync-join-page.sh — publish docs/ONBOARDING.md as the served /join.md.
#
# The public contract page has exactly one source of truth: the repository file
# docs/ONBOARDING.md. This script copies it to the path the proxy maps
# `/join.md` to (bind it to ${JOIN_PAGE_PATH}) and then compares both sides with
# sha256sum, so a partial copy or a stale destination cannot pass silently.
#
# Usage:
#   bash deploy/sync-join-page.sh <served-path>
#   JOIN_PAGE_PATH=/srv/flute/join.md bash deploy/sync-join-page.sh
#
# Exit codes: 0 = copied and identical, 1 = copy did not verify,
#             2 = usage / missing source / missing destination argument.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SOURCE="${SOURCE:-$REPO_ROOT/docs/ONBOARDING.md}"
TARGET="${1:-${JOIN_PAGE_PATH:-}}"

die() { echo "[sync-join-page] ERROR: $*" >&2; exit 2; }

[ -n "$TARGET" ] || die "missing served path (argument or JOIN_PAGE_PATH)"
[ -f "$SOURCE" ] || die "source page not found: $SOURCE"

target_dir="$(dirname "$TARGET")"
mkdir -p "$target_dir" || die "cannot create $target_dir"

# Write next to the destination and rename, so a reader never sees half a file.
tmp="$(mktemp "${TARGET}.tmp.XXXXXX")"
cleanup() { rm -f "$tmp"; }
trap cleanup EXIT HUP INT TERM

cp "$SOURCE" "$tmp" || die "copy failed: $SOURCE -> $tmp"
chmod 0644 "$tmp"
mv -f "$tmp" "$TARGET" || die "rename failed: $tmp -> $TARGET"

src_sum="$(sha256sum "$SOURCE" | awk '{print $1}')"
dst_sum="$(sha256sum "$TARGET" | awk '{print $1}')"

echo "[sync-join-page] source $src_sum $SOURCE"
echo "[sync-join-page] served $dst_sum $TARGET"

if [ "$src_sum" != "$dst_sum" ]; then
  echo "[sync-join-page] RED: served page does not match the repository file" >&2
  exit 1
fi

echo "[sync-join-page] OK: served page matches docs/ONBOARDING.md"
