#!/bin/bash
# Publish just the standalone reports, preserving the rest of the live book.
set -euo pipefail
cd "$(dirname "$0")"

branch=$(git symbolic-ref --short HEAD 2>/dev/null || true)
if [ "$branch" != "main" ]; then
  echo "Refusing to publish from branch '${branch:-detached}'; switch to main first." >&2
  exit 1
fi
if [ -n "$(git status --porcelain)" ]; then
  echo "Refusing to publish from a dirty working tree; commit or stash changes first." >&2
  exit 1
fi

site=$(mktemp -d)
trap 'rm -rf "$site"' EXIT
git clone --depth 1 --filter=blob:none --sparse --branch gh-pages \
  "$(git remote get-url origin)" "$site"
git -C "$site" sparse-checkout set reports
rm -rf "$site/reports"
QUARTO_PROJECT_OUTPUT_DIR="$site" python3 build_reports.py
git -C "$site" add -A -- reports
if git -C "$site" diff --cached --quiet; then
  echo "Published reports are up to date."
  exit 0
fi
git -C "$site" commit -m "Update interactive empirical reports"
git -C "$site" push origin HEAD:gh-pages
