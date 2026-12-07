# Project variables + S3 credentials. Use it with:  source src/env.sh
#
# Onyxia injects S3 credentials in the service environment when it starts, but they
# expire. If they do not work anymore we fall back on the "default" AWS profile.
# The bucket has the name of the namespace. Depending on the image KUBERNETES_NAMESPACE
# is not always set, so we read it from the service account of the pod.

NS_FILE=/var/run/secrets/kubernetes.io/serviceaccount/namespace
export BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:-$(cat "$NS_FILE" 2>/dev/null)}}"
export PREFIX="${PREFIX:-bigdata_project}"
export AWS_S3_ENDPOINT="${AWS_S3_ENDPOINT:-s3.seaweedfs.adm.adaltas.cloud}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
# read by the aws cli, so we do not have to repeat --endpoint-url in every command
export AWS_ENDPOINT_URL="https://${AWS_S3_ENDPOINT}"

if ! aws s3 ls "s3://${BUCKET}/" >/dev/null 2>&1; then
  echo "service credentials expired, using the default AWS profile"
  unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
  eval "$(aws configure export-credentials --profile default --format env)"
fi

echo "BUCKET=${BUCKET}  PREFIX=${PREFIX}  ENDPOINT=${AWS_S3_ENDPOINT}"
aws s3 ls "s3://${BUCKET}/" >/dev/null && echo "S3 access OK"
