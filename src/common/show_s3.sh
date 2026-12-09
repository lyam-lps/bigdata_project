#!/usr/bin/env bash
# Lists what is in the bucket for the project (raw, silver, gold, reports), with the namespace
# and the date on top, so that a screenshot of the output is usable as evidence.
# Usage, from the repository root: bash src/common/show_s3.sh
set -euo pipefail
source src/common/env.sh >/dev/null
echo "namespace=$KUBERNETES_NAMESPACE  date=$(date '+%Y-%m-%d %H:%M:%S %Z')"
for prefix in raw silver gold reports; do
  echo "===== s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX/$prefix/"
  # _SUCCESS files are empty markers written by Spark, they only add noise
  aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX/$prefix/" --recursive --human-readable --summarize \
    | grep -v "_SUCCESS" || true
done
