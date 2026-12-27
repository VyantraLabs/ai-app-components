#!/bin/sh
# The value of the image label org.aiplane.git-sha: HEAD, plus "-dirty" when src/ or deploy/ has uncommitted changes.
cd "$(dirname "$0")/../.." || exit 1
sha=$(git rev-parse HEAD 2>/dev/null) || { echo unknown; exit 0; }
[ -z "$(git status --porcelain -- src deploy pyproject.toml)" ] || sha="$sha-dirty"
echo "$sha"
