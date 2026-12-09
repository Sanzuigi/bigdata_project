#!/usr/bin/env bash
# Runs the whole pipeline in order. Each step can also be launched alone.
#   STEPS="01 02"  runs only these steps (default: all of them)
set -euo pipefail
export PYTHONUNBUFFERED=1  # so the logs show each line when it is printed
cd "$(dirname "$0")"
source ./env.sh
STEPS="${STEPS:-00 01 02 03 04}"
SUBMIT="spark-submit --master local[*]"
mkdir -p ../logs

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
