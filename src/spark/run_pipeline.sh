#!/usr/bin/env bash
# Runs the Spark pipeline on the files of the bucket and keeps a copy of the output.
# Usage, from the repository root: bash src/spark/run_pipeline.sh [master]
#   master is local[2] by default: the vscode-pyspark service has 2 CPU.
#   Run it once with local[1] as well, for the comparison in the report.
set -euo pipefail
source src/common/env.sh
MASTER="${1:-local[2]}"
mkdir -p evidence/logs
LOG="evidence/logs/spark_$(date +%Y%m%d_%H%M%S)_${MASTER//[\[\]\*]/}.log"

{
  echo "namespace=$KUBERNETES_NAMESPACE date=$(date '+%Y-%m-%d %H:%M:%S %Z') master=$MASTER"
  # Spark needs this jar to read s3a:// paths (it ships with the image used in the labs)
  ls "$SPARK_HOME/jars" | grep -i hadoop-aws || echo "WARNING: hadoop-aws jar not found"
  START=$(date +%s)
  spark-submit \
    --master "$MASTER" \
    --driver-memory 1g \
    src/spark/pipeline.py \
    --raw "s3a://$LAB_BUCKET_NAME/$PROJECT_PREFIX/raw" \
    --out "s3a://$LAB_BUCKET_NAME/$PROJECT_PREFIX"
  echo "end date=$(date '+%Y-%m-%d %H:%M:%S %Z') wall_clock_s=$(( $(date +%s) - START ))"
} 2>&1 | grep -v " WARN \|^WARNING: Using incubator" | tee "$LOG"
echo "log saved in $LOG"
