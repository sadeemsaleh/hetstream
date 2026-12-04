#!/usr/bin/env bash
# Local install without Docker: creates .venv-spark and .venv-flink
set -euo pipefail
cd "$(dirname "$0")"
command -v java >/dev/null || { echo "Java 17 or 21 is required (java not found)"; exit 1; }
if command -v uv >/dev/null; then
  uv venv -p 3.11 .venv-spark && uv pip install -p .venv-spark/bin/python -r requirements-spark.txt
  uv venv -p 3.11 .venv-flink && uv pip install -p .venv-flink/bin/python -r requirements-flink.txt
else
  PY=${PYTHON:-python3.11}
  $PY -m venv .venv-spark && .venv-spark/bin/pip install -r requirements-spark.txt
  $PY -m venv .venv-flink && .venv-flink/bin/pip install -r requirements-flink.txt
fi
echo "Environments ready."
