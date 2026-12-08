#!/usr/bin/env bash
# Bronze layer: download the two Gutenberg editions and push them, untouched, to S3.
# Uses the aws cli, configured by env.sh (source src/env.sh first).
set -euo pipefail

: "${BUCKET:?export BUCKET=<your onyxia username>}"
PREFIX="${PREFIX:-bigdata_project}"
DEST="s3://${BUCKET}/${PREFIX}/bronze"
HERE="$(cd "$(dirname "$0")" && pwd)"
WORK="$(mktemp -d)"

echo "[$(date '+%F %T')] downloading into ${WORK}"
curl -fsSL -o "${WORK}/pg1404.txt" https://www.gutenberg.org/cache/epub/1404/pg1404.txt
curl -fsSL -o "${WORK}/pg18.txt"   https://www.gutenberg.org/cache/epub/18/pg18.txt

# small manifest so we know exactly which version of the files we worked on
{
  echo "file,bytes,sha256,downloaded_at"
  for f in pg1404.txt pg18.txt; do
    echo "${f},$(stat -c %s "${WORK}/${f}"),$(sha256sum "${WORK}/${f}" | cut -d' ' -f1),$(date -u '+%FT%TZ')"
  done
} > "${WORK}/manifest.csv"
cat "${WORK}/manifest.csv"

for f in pg1404.txt pg18.txt manifest.csv; do
  aws s3 cp --only-show-errors "${WORK}/${f}" "${DEST}/gutenberg/${f}"
done
aws s3 cp --only-show-errors "${HERE}/reference/authorship_reference.csv" "${DEST}/reference/authorship_reference.csv"

echo "[$(date '+%F %T')] bronze content:"
aws s3 ls --recursive --human-readable --summarize "${DEST}/"
rm -rf "${WORK}"
