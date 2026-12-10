#!/usr/bin/env bash
# Runs the whole pipeline in order. Each step can also be launched alone.
#   SPARK_MASTER=local[2]  (default) runs Spark inside the service pod (2 CPU / 2 GB limit)
#   SPARK_MASTER=k8s://https://kubernetes.default.svc:443  runs the executors as pods
#   STEPS="01 02"  runs only these steps (default: all of them)
set -euo pipefail
export PYTHONUNBUFFERED=1  # so the logs show each line when it is printed
cd "$(dirname "$0")"
source ./env.sh
MASTER="${SPARK_MASTER:-local[2]}"
STEPS="${STEPS:-00 01 02 03 04}"
# with executors on k8s the driver only plans the jobs, and VS Code already takes ~800 MB
# of the 2 GB of the pod (a 1 GB driver got the pod OOM-killed), so 600m is enough there
if [[ "${MASTER}" == k8s://* ]]; then DEFAULT_DRIVER_MEMORY=600m; else DEFAULT_DRIVER_MEMORY=1g; fi
SUBMIT="spark-submit --master ${MASTER} --driver-memory ${DRIVER_MEMORY:-${DEFAULT_DRIVER_MEMORY}}"
mkdir -p ../logs

if [[ "${MASTER}" == k8s://* ]]; then
  # small executors that fit in the namespace quota, see k8s/spark-executors.conf
  while read -r key value; do
    [[ -z "${key}" || "${key}" == \#* ]] && continue
    SUBMIT+=" --conf ${key}=${value}"
  done < ../k8s/spark-executors.conf
  SUBMIT+=" --conf spark.kubernetes.executor.podTemplateFile=$(cd ../k8s && pwd)/executor-pod-template.yaml"
  # the executors use the same image as this pod, so Spark, Python and the S3 jars are the same
  # versions, and they call back the driver on the IP of this pod (its name is not in the DNS)
  POD_IMAGE=$(kubectl get pod "$(hostname)" -o jsonpath='{.spec.containers[0].image}')
  SUBMIT+=" --conf spark.kubernetes.namespace=${BUCKET}"
  SUBMIT+=" --conf spark.kubernetes.container.image=${POD_IMAGE}"
  SUBMIT+=" --conf spark.driver.host=$(hostname -i)"
  # trace of the executor pods while the jobs run (kubectl is in the image)
  ( while true; do
      echo "--- $(date '+%F %T')"
      kubectl get pods -l app=federalist-pipeline -o wide 2>&1
      sleep 5
    done ) > "../logs/$(date +%Y%m%d_%H%M%S)_k8s_pods.log" &
  WATCH=$!
  trap 'kill ${WATCH} 2>/dev/null' EXIT
fi

run() {  # keeps a log of every step, with the date of the run in the name
  local name=$1; shift
  [[ " ${STEPS} " == *" ${name:0:2} "* ]] || return 0
  echo "== ${name}"
  "$@" 2>&1 | tee "../logs/$(date +%Y%m%d_%H%M%S)_${name}.log"
}

run 00_ingest     bash 00_ingest.sh
run 01_silver     ${SUBMIT} 01_bronze_to_silver.py
run 02_gold       ${SUBMIT} 02_silver_to_gold.py
run 03_verify     python 03_verify_duckdb.py
run 04_benchmark  ${SUBMIT} 04_benchmark.py
