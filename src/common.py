"""Shared paths and helpers for the Federalist pipeline."""
import os
from pathlib import Path

BUCKET = os.environ.get("BUCKET")
PREFIX = os.environ.get("PREFIX", "bigdata_project")
if not BUCKET:
    raise SystemExit("BUCKET is not set (export BUCKET=<your onyxia username>)")

ROOT = f"s3a://{BUCKET}/{PREFIX}"
BRONZE = f"{ROOT}/bronze"
SILVER = f"{ROOT}/silver"
GOLD = f"{ROOT}/gold"

REF_DIR = Path(__file__).resolve().parent / "reference"

# the canonical edition used for the attribution (pg18 is only used to cross-check the text)
CANONICAL_EDITION = "pg1404"
CANDIDATES = ["HAMILTON", "MADISON", "JAY"]


def read_words(name):
    return [w.strip() for w in (REF_DIR / name).read_text().splitlines() if w.strip()]


def get_spark(app_name):
    from pyspark.sql import SparkSession

    # 200 shuffle partitions (the default) is made for big tables. Our data is ~2 MB, so each
    # shuffle was 200 tiny tasks and ~40 s per job; 8 is enough (see the report for the timings)
    b = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .config("spark.log.level", "WARN")
    )
    # S3 settings come from the environment (see env.sh), so the same code runs in any Onyxia service
    endpoint = os.environ.get("AWS_S3_ENDPOINT")
    if endpoint:
        b = b.config("spark.hadoop.fs.s3a.endpoint", f"https://{endpoint}").config(
            "spark.hadoop.fs.s3a.path.style.access", "true"
        )
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        b = b.config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"]).config(
            "spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"]
        )
        if os.environ.get("AWS_SESSION_TOKEN"):
            b = b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"]).config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
        else:
            b = b.config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def to_roman(n):
    vals = [(100, "C"), (90, "XC"), (50, "L"), (40, "XL"), (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I")]
    out = ""
    for v, s in vals:
        while n >= v:
            out += s
            n -= v
    return out
