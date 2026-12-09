#!/usr/bin/env bash
# Ingestion: runs the Kubernetes Job that downloads the raw files and copies them to S3.
# Usage, from the repository root: bash src/ingest/run_ingest.sh
set -euo pipefail
source src/common/env.sh
mkdir -p evidence/logs

# Both must answer "yes", otherwise the Onyxia service needs the admin role
kubectl auth can-i create jobs
kubectl auth can-i create secrets

# Endpoint and bucket go in a ConfigMap, credentials in a Secret, like in the S3 lab.
# "--dry-run | apply" creates them the first time and updates them on the next runs.
kubectl create configmap s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile 'default' || echo us-east-1)" \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" \
  --dry-run=client -o yaml | kubectl apply -f -

# The credentials go through a temporary file that is deleted right after, never printed
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env \
  --dry-run=client -o yaml | kubectl apply -f -
rm s3.env

# A Job can't be modified once created: we delete the previous run before starting a new one
kubectl delete job ingest-raw --ignore-not-found
kubectl apply -f k8s/job-ingest-raw.yaml
kubectl wait --for=condition=complete job/ingest-raw --timeout=300s

LOG="evidence/logs/ingest_$(date +%Y%m%d_%H%M%S).log"
{
  echo "namespace=$KUBERNETES_NAMESPACE date=$(date '+%Y-%m-%d %H:%M:%S %Z')"
  kubectl get job ingest-raw -o wide
  kubectl get pods -l job-name=ingest-raw -o wide
  echo "--- logs initContainer download"
  kubectl logs job/ingest-raw -c download
  echo "--- logs container upload"
  kubectl logs job/ingest-raw -c upload
} | tee "$LOG"
echo "log saved in $LOG"
