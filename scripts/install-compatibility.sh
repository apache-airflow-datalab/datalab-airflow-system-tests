#!/usr/bin/env bash
set -euo pipefail

target=$1
runtime="$PWD/.local/airflow"
if [[ "$target" =~ ^3\.[0-9]+\.[0-9]+rc[0-9]+$ ]]; then
    if [[ ! "$PROVIDER_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "Set DATALAB_PROVIDER_VERSION to an exact provider release."
        exit 1
    fi
    uv venv --python 3.12 "$runtime"
    uv pip install --python "$runtime/bin/python" "apache-airflow==$target" \
        "apache-airflow-core==$target" "datalab-python-sdk==$DATALAB_SDK_VERSION" \
        "apache-airflow-providers-datalab==$PROVIDER_VERSION"
elif [[ "$target" =~ ^[0-9a-f]{40}$ ]]; then
    source_dir="$PWD/.local/airflow-source"
    git clone --filter=tree:0 --no-checkout --single-branch --branch main --no-tags \
        https://github.com/apache/airflow.git "$source_dir"
    cd "$source_dir"
    if ! git rev-list --first-parent origin/main | grep -Fx "$target" >/dev/null; then
        echo "Select a commit on the first-parent history of apache/airflow main."
        exit 1
    fi
    git checkout --detach "$target"
    test "$(git rev-parse HEAD)" = "$target"
    test -f providers/datalab/pyproject.toml
    UV_PROJECT_ENVIRONMENT="$runtime" uv sync --locked --python 3.12 --no-dev --extra datalab
else
    echo "Expected an exact Airflow 3 RC version or full lowercase upstream commit SHA."
    exit 1
fi
