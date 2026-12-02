#!/usr/bin/env bash
# Six counterbalanced A/B/C blocks by default; test after starting disposable brokers.
set -euo pipefail
cd "$(dirname "$0")"
exec uv run --frozen python tools/benchmark_matrix.py "$@"
