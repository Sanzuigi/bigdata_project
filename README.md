# Who wrote the disputed Federalist Papers? A lakehouse answer to a 1788 mystery

## Authors

- HOMSI Roy
- GRAND Mathis

Group Gr03, ECE Paris, Big Data Framework, 2026.

## Prerequisites

- An Onyxia account on `onyxia.adm.adaltas.cloud` and a running **vscode-pyspark** service (Spark, Python, `aws`, `kubectl` and DuckDB are already in the image).
- Write access to your bucket on the course S3 (`s3.seaweedfs.adm.adaltas.cloud`). The bucket has the same name as the namespace (`user-<onyxia-id>`).
- `pip install -r src/requirements.txt` (only needed for the DuckDB check, the rest is in the image).

## Dataset

| | |
|---|---|
| Name | *The Federalist Papers*, Project Gutenberg eBook #1404 (main edition) and eBook #18 (second edition, used to cross-check the text) |
| URL | https://www.gutenberg.org/ebooks/1404 and https://www.gutenberg.org/ebooks/18 |
| License | Public domain in the USA, distributed under the Project Gutenberg License |
| Downloaded | 9 December 2026 (SHA-256 of each file kept in `bronze/gutenberg/manifest.csv`) |
| Size | 1,186,849 B + 1,213,410 B + 1.7 KB reference table = **2.3 MiB** of raw data |

The reference table `src/reference/authorship_reference.csv` (85 rows) is written by us from the authorship accepted by historians: 51 Hamilton, 14 Madison, 5 Jay, 3 joint, 12 disputed (Nos. 49-58, 62, 63).

## Problem statement

In 1788, 85 essays defending the new US Constitution were published under one pen name, "Publius", and both Hamilton and Madison later claimed 12 of them. We want to know if the writing style alone, measured with word frequencies at scale on Spark, can say who wrote these 12 essays. We check our answer against the famous statistical study of Mosteller & Wallace (1964) and with a second engine (DuckDB).

## S3 paths

Bucket `user-r-homsi-ece`, prefix `bigdata_project/`:

| Layer | Path | Content |
|---|---|---|
| raw (bronze) | `s3://user-r-homsi-ece/bigdata_project/bronze/gutenberg/` | `pg1404.txt`, `pg18.txt`, `manifest.csv` |
| raw (bronze) | `s3://user-r-homsi-ece/bigdata_project/bronze/reference/` | `authorship_reference.csv` |
| processed (silver) | `s3://user-r-homsi-ece/bigdata_project/silver/` | `papers/`, `tokens/`, `quality/`, `edition_diff/` (Parquet, partitioned by edition) |
| processed (gold) | `s3://user-r-homsi-ece/bigdata_project/gold/` | `word_rates/`, **`attribution/`** (final dataset), `attribution_csv/`, `marker_summary/`, `metrics/`, `verification/`, `benchmarks/` |
| benchmark copies | `s3://user-r-homsi-ece/bigdata_project/benchmark/` | the tokens table written as CSV, JSON and Parquet, only used by `04_benchmark.py` |

After a full run: 77 objects, 36.8 MiB (2.3 MiB raw, ~3 MiB silver and gold, the rest is the CSV/JSON copies of the benchmark).

## Reproduction

From a terminal of the vscode-pyspark service:

```bash
git clone https://github.com/Sanzuigi/bigdata_project.git && cd bigdata_project
source src/env.sh                     # BUCKET, PREFIX, S3 endpoint and credentials
bash src/run_all.sh                   # runs the 5 steps below and keeps a log of each one in logs/
STEPS="03 04" bash src/run_all.sh     # only some of the steps
```

Or step by step (each step only reads what the previous one wrote on S3, so any step can be run again alone):

```bash
bash src/00_ingest.sh                                                   # download + upload bronze
spark-submit --master 'local[2]' --driver-memory 1g src/01_bronze_to_silver.py
spark-submit --master 'local[2]' --driver-memory 1g src/02_silver_to_gold.py
python src/03_verify_duckdb.py                                          # independent check, exit code 1 if a check fails
spark-submit --master 'local[2]' --driver-memory 1g src/04_benchmark.py # measurements for the report
```

- **Restart:** every Spark write uses `mode("overwrite")`, so a failed step is simply launched again; nothing has to be cleaned by hand. To start from zero: `aws s3 rm --recursive s3://$BUCKET/bigdata_project/`.
- **Memory:** the service container is limited to 2 CPU / 2000 MiB. `local[*]` sees the 24 cores of the node and the default 2 GB driver gets the pod OOM-killed, so we use `local[2]` with a 1 GB driver.
- **On Kubernetes executors:** `SPARK_MASTER=k8s://https://kubernetes.default.svc:443 bash src/run_all.sh` adds the settings of `k8s/spark-executors.conf` and the pod template `k8s/executor-pod-template.yaml` (same image as the service, driver on the IP of the pod, 600m driver), and logs the executor pods in `logs/`. The executor pod asks for 200m CPU and 832 MiB, and the namespace only allows 1 GiB of requested memory in total: we paused our second service and lowered the memory request of this one to 150Mi (`kubectl patch statefulset <service> --type=json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/resources/requests/memory","value":"150Mi"}]'`). The sizes we tried before are in the comments of `k8s/spark-executors.conf`.
- **Expired credentials:** Onyxia credentials expire. `env.sh` tests them and falls back on the `default` AWS profile; if both fail, relaunch the service to get new ones.

## Result of the last full run (9 Dec 2026, 13:12 to 13:18 UTC, `local[2]`)

| Step | Time | Output |
|---|---|---|
| 00 ingest | 9 s | 4 raw objects, 2.3 MiB, same SHA-256 as the first download |
| 01 silver | 110 s | 85 essays per edition, 375,581 tokens, quality table |
| 02 gold | 84 s | Delta leave-one-out 67/70, Poisson 65/65, 11 of the 12 disputed essays given to Madison by both methods, No. 55 left uncertain |
| 03 verify (DuckDB) | 75 s | 9/9 checks passed, DuckDB and Spark agree to 0.005 nats, No. 55 at 317:1 for Madison |
| 04 benchmark | 59 s | see the report |

Steps 01 and 02 again with one executor pod on Kubernetes (9 Dec 2026, 17:09 to 17:14 UTC): 159 s and 116 s, same 375,581 tokens and same results (67/70, 65/65, 11 of 12). Slower than `local[2]` because the executor has one core and the data is small, but the same code runs without change.

Screenshots of each step are in `evidence/`.
