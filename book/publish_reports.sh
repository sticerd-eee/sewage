#!/usr/bin/env bash
# Publish the standalone empirical reports to origin/gh-pages, preserving the
# rest of the live Quarto book. Requires a clean checkout on `main`; clones
# only `reports/` via a blobless sparse checkout, rebuilds via build_reports.py,
# and commits/pushes only if published outputs changed.
#
# Usage: bash book/publish_reports.sh
set -euo pipefail
cd "$(dirname "$0")"

# 1. Verify clean main checkout
branch=$(git symbolic-ref --short HEAD 2>/dev/null || true)
if [ "$branch" != "main" ]; then
  echo "Refusing to publish from branch '${branch:-detached}'; switch to main first." >&2
  exit 1
fi
if [ -n "$(git status --porcelain)" ]; then
  echo "Refusing to publish from a dirty working tree; commit or stash changes first." >&2
  exit 1
fi

# 2. Sparse-clone gh-pages and rebuild reports
site=$(mktemp -d)
trap 'rm -rf "$site"' EXIT
git clone --depth 1 --filter=blob:none --sparse --branch gh-pages \
  "$(git remote get-url origin)" "$site"
git -C "$site" sparse-checkout set reports
rm -rf "$site/reports"
QUARTO_PROJECT_OUTPUT_DIR="$site" python3 build_reports.py

# 3. Commit and push if reports changed
git -C "$site" add -A -- reports
if git -C "$site" diff --cached --quiet; then
  echo "Published reports are up to date."
  exit 0
fi
git -C "$site" commit -m "Update interactive empirical reports"
git -C "$site" push origin HEAD:gh-pages
