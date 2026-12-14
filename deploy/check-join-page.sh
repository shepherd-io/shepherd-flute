#!/usr/bin/env bash
# check-join-page.sh — fail when the served /join.md has drifted from the repo.
#
# Compares sha256 of the page the proxy serves with sha256 of
# docs/ONBOARDING.md. Run it from CI or from a periodic check on the proxy host:
# a hand-edited public page (or a repo edit that was never re-published) must be
# visible as a failure, not as a slow divergence.
#
# Usage:
#   bash deploy/check-join-page.sh <served-path>
#   JOIN_PAGE_PATH=/srv/flute/join.md bash deploy/check-join-page.sh
#
# Exit codes: 0 = identical, 1 = drifted, 2 = usage / missing file.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SOURCE="${SOURCE:-$REPO_ROOT/docs/ONBOARDING.md}"
TARGET="${1:-${JOIN_PAGE_PATH:-}}"

die() { echo "[check-join-page] ERROR: $*" >&2; exit 2; }

[ -n "$TARGET" ] || die "missing served path (argument or JOIN_PAGE_PATH)"
[ -f "$SOURCE" ] || die "source page not found: $SOURCE"
[ -f "$TARGET" ] || die "served page not found: $TARGET"

src_sum="$(sha256sum "$SOURCE" | awk '{print $1}')"
dst_sum="$(sha256sum "$TARGET" | awk '{print $1}')"

if [ "$src_sum" != "$dst_sum" ]; then
  echo "[check-join-page] RED: served page differs from docs/ONBOARDING.md" >&2
  echo "[check-join-page]   repo $src_sum $SOURCE" >&2
  echo "[check-join-page]   page $dst_sum $TARGET" >&2
  echo "[check-join-page] re-publish with: bash deploy/sync-join-page.sh $TARGET" >&2
  exit 1
fi

echo "[check-join-page] OK: $dst_sum (served page matches docs/ONBOARDING.md)"
