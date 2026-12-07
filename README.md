# Who wrote the disputed Federalist Papers? A Spark stylometry pipeline on Onyxia

## Authors

- HOMSI Roy
- GRAND Mathis

## Prerequisites

- An account on the Onyxia platform with an S3 bucket (here `user-r-homsi-ece`).
- A **vscode-pyspark** service launched from the Onyxia catalog (Spark, Python, `mc`, `kubectl` included).
- Python packages for the verification and benchmark steps: `pip install -r src/requirements.txt`.

## Dataset

| | |
|---|---|
| Name | *The Federalist Papers*, Project Gutenberg eBook #1404 (main edition) and #18 (second edition, used for cross-checking) |
| URL | https://www.gutenberg.org/cache/epub/1404/pg1404.txt and https://www.gutenberg.org/cache/epub/18/pg18.txt |
| License | Public domain in the USA, Project Gutenberg License |
| Download date | _TODO (written by the ingestion step in `manifest.csv`)_ |
| Size | 1,186,849 + 1,213,410 bytes = 2.29 MiB, plus our reference table `src/reference/authorship_reference.csv` |

## Problem statement

Twelve of the 85 Federalist Papers (1787-1788) were claimed by both Alexander Hamilton and James Madison.
Using only the frequency of function words, computed in a Spark pipeline on Onyxia, we attribute each disputed essay to one of the two authors.
We check that our answer matches the published result of Mosteller and Wallace (1964) and recompute it with a second engine (DuckDB).

## S3 paths

| Layer | Path |
|---|---|
| Raw (bronze) | `s3://user-r-homsi-ece/bigdata_project/bronze/` |
| Processed (silver) | `s3://user-r-homsi-ece/bigdata_project/silver/` |
| Final (gold) | `s3://user-r-homsi-ece/bigdata_project/gold/` |

## How to reproduce

_TODO: step-by-step commands, restart procedure._
