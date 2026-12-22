#!/usr/bin/env bash
set -euo pipefail

branch=refs/heads/dashboard-history
if git ls-remote --exit-code origin "$branch" >/dev/null; then
    git fetch --no-tags origin "$branch"
    git show FETCH_HEAD:history.json > "$1"
    git rev-parse FETCH_HEAD
else
    status=$?
    if [[ "$status" != 2 ]]; then
        exit "$status"
    fi
fi
