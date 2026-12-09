# To source at the start of every new terminal of the vscode-pyspark service:
#   source src/common/env.sh
# The other scripts source it too, so running them directly also works.

# On Onyxia the bucket has the same name as the namespace (user-<username>)
export LAB_BUCKET_NAME="${KUBERNETES_NAMESPACE:?KUBERNETES_NAMESPACE is not set, run this inside Onyxia}"
export PROJECT_PREFIX="project"
export S3_BASE="s3://${LAB_BUCKET_NAME}/${PROJECT_PREFIX}"

export S3_ENDPOINT_URL="$(aws configure get endpoint_url --profile 'default' || echo "https://$AWS_S3_ENDPOINT")"
# Spark wants the host name alone, without https://
export AWS_S3_ENDPOINT="${S3_ENDPOINT_URL#https://}"

# Onyxia credentials only last about 12 h. The AWS_* variables of an old terminal can be
# outdated, so we reload them from the "default" profile (the one the Onyxia script updates).
eval "$(aws configure export-credentials --profile 'default' --format env)"

echo "namespace : $KUBERNETES_NAMESPACE"
echo "bucket    : $LAB_BUCKET_NAME"
echo "S3 base   : $S3_BASE"
echo "endpoint  : $S3_ENDPOINT_URL"
date '+date      : %Y-%m-%d %H:%M:%S %Z'
