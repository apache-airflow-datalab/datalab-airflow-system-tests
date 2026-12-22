#!/usr/bin/env bash
set -euo pipefail

branch=refs/heads/dashboard-history
parent=$(bash scripts/fetch-history.sh site/history.json)
set --
if [[ -n "$parent" ]]; then
    set -- -p "$parent"
fi

uv run --locked --no-dev -m datalab_airflow_system_tests history site/history.json
blob=$(git hash-object -w site/history.json)
tree=$(printf '100644 blob %s\thistory.json\n' "$blob" | git mktree)
commit=$(git -c user.name='github-actions[bot]' \
    -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
    commit-tree "$tree" "$@" -m "Record system test run $RUN_ID")
git push origin "$commit:$branch"
