#!/bin/bash
# Copies the daemon's source into the add-on folder (xcomfort-dev/src),
# so Home Assistant can build it. Run after changing the code, then copy
# xcomfort-dev/ to the /addons share on Home Assistant.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
dest="$repo/hassio/xcomfort-dev/src"

rm -rf "$dest"
mkdir -p "$dest"
rsync -a \
    --include='*/' \
    --include='*.go' --include='go.mod' --include='go.sum' \
    --include='third_party/**' \
    --exclude='*_test.go' --exclude='*' \
    --prune-empty-dirs \
    --exclude='hassio/' \
    "$repo/" "$dest/"
# Never ship test files or anything outside the Go source tree.
find "$dest" -name '*_test.go' -delete
rm -rf "$dest/hassio"

echo "Synced $(git -C "$repo" rev-parse --short HEAD) into $dest"
