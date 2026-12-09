#!/usr/bin/env bash
# Runs the DuckDB check (Spark result vs recomputation from raw) and the CSV/Parquet benchmark.
# Usage, from the repository root: bash src/verify/run_verify.sh
set -euo pipefail
source src/common/env.sh
mkdir -p evidence/logs
LOG="evidence/logs/verify_$(date +%Y%m%d_%H%M%S).log"
{
  # uv installs DuckDB in a throwaway environment, nothing to set up beforehand
  uv run --with duckdb python src/verify/verify_duckdb.py \
    --raw "$S3_BASE/raw" --gold "$S3_BASE/gold/country_waves"
  uv run --with duckdb python src/bench/bench_formats.py --base "$S3_BASE"
} 2>&1 | tee "$LOG"
echo "log saved in $LOG"
