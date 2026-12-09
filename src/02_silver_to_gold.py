"""Gold layer: word rates per essay, then two attribution methods.

  1. Burrows' Delta on the 70 function words of Mosteller & Wallace
  2. Poisson log-odds (Madison vs Hamilton) on their marker words

Known essays are always scored leave-one-out (the essay is removed from its
author's profile before being scored), so the accuracy we report is honest.

Outputs:
  gold/word_rates       essay x word -> count, rate per 1000 words
  gold/attribution      final dataset: one row per essay, both scores, verdict
  gold/marker_summary   average rate of the famous marker words per group
  gold/metrics          leave-one-out accuracy of each method
"""
import math
import time
from datetime import datetime

from pyspark.sql import functions as F

from common import BRONZE, CANONICAL_EDITION, CANDIDATES, GOLD, SILVER, get_spark, read_words

t0 = time.time()
spark = get_spark("federalist-02-gold")
print(f"[{datetime.now():%F %T}] spark {spark.version} | master={spark.sparkContext.master}")

FW = read_words("function_words.txt")
MW = read_words("marker_words.txt")
words = spark.createDataFrame(
    [(w, w in FW, w in MW) for w in sorted(set(FW) | set(MW))], "word string, is_function boolean, is_marker boolean"
)

ref = spark.read.csv(f"{BRONZE}/reference/authorship_reference.csv", header=True, inferSchema=True)
papers = (
    spark.read.parquet(f"{SILVER}/papers")
    .where(f"edition = '{CANONICAL_EDITION}' and occurrence = 1")
    .select("paper_no", "n_tokens")
    .join(ref, "paper_no")
)
tokens = spark.read.parquet(f"{SILVER}/tokens").where(f"edition = '{CANONICAL_EDITION}'")

# ---------------------------------------------------------------- word rates
counts = tokens.join(F.broadcast(words.select("word")), tokens.token == words.word).groupBy("paper_no", "word").count()
rates = (
    papers.crossJoin(F.broadcast(words))
    .join(counts, ["paper_no", "word"], "left")
    .withColumn("n", F.coalesce("count", F.lit(0)))
    .drop("count")
    .withColumn("rate", 1000.0 * F.col("n") / F.col("n_tokens"))
    .cache()
)
rates.write.mode("overwrite").parquet(f"{GOLD}/word_rates")
print(f"word_rates rows: {rates.count()}")

is_train = (F.col("status") == "known") & F.col("reference_author").isin(CANDIDATES)

# ---------------------------------------------------------------- 1) Burrows' Delta
fw = rates.where("is_function")
stats = fw.where(is_train).groupBy("word").agg(F.avg("rate").alias("mu"), F.stddev_pop("rate").alias("sd"))
z = fw.join(stats, "word").withColumn("z", (F.col("rate") - F.col("mu")) / F.col("sd"))

author_sums = (
    z.where(is_train)
    .groupBy(F.col("reference_author").alias("author"), "word")
    .agg(F.sum("z").alias("sum_z"), F.count("*").alias("n_papers"))
)
own = F.col("reference_author") == F.col("author")
delta = (
    z.join(author_sums, "word")
    .withColumn(
        "centroid",
        (F.col("sum_z") - F.when(own, F.col("z")).otherwise(0)) / (F.col("n_papers") - F.when(own, 1).otherwise(0)),
    )
    .groupBy("paper_no", "author")
    .agg(F.avg(F.abs(F.col("z") - F.col("centroid"))).alias("delta"))
    .groupBy("paper_no")
    .pivot("author", CANDIDATES)
    .agg(F.first("delta"))
)
for a in CANDIDATES:
    delta = delta.withColumnRenamed(a, f"delta_{a.lower()}")
best = F.least(*[F.col(f"delta_{a.lower()}") for a in CANDIDATES])
delta = delta.withColumn(
    "delta_pred",
    F.when(best == F.col("delta_hamilton"), "HAMILTON").when(best == F.col("delta_madison"), "MADISON").otherwise("JAY"),
)

# ---------------------------------------------------------------- 2) Poisson log-odds Madison vs Hamilton
K = len(MW)
mw = rates.where("is_marker")
tot = (
    mw.where(is_train & F.col("reference_author").isin("HAMILTON", "MADISON"))
    .groupBy("word")
    .pivot("reference_author", ["HAMILTON", "MADISON"])
    .agg(F.sum("n").alias("n"), F.sum("n_tokens").alias("t"))
)


def loo_rate(author):
    a = author.upper()
    mine = (F.col("reference_author") == a) & (F.col("status") == "known")
    n = F.col(f"{a}_n") - F.when(mine, F.col("n")).otherwise(0)
    t = F.col(f"{a}_t") - F.when(mine, F.col("n_tokens")).otherwise(0)
    return (n + 0.5) / (t + 0.5 * K)


poisson = (
    mw.join(tot, "word")
    .withColumn("r_h", loo_rate("HAMILTON"))
    .withColumn("r_m", loo_rate("MADISON"))
    .withColumn("llr", F.col("n") * F.log(F.col("r_m") / F.col("r_h")) - F.col("n_tokens") * (F.col("r_m") - F.col("r_h")))
    .groupBy("paper_no")
    .agg(F.sum("llr").alias("llr_madison_vs_hamilton"))
    .withColumn("log10_odds_madison", F.round(F.col("llr_madison_vs_hamilton") / math.log(10), 2))
    .withColumn("poisson_pred", F.when(F.col("llr_madison_vs_hamilton") > 0, "MADISON").otherwise("HAMILTON"))
)

# ---------------------------------------------------------------- final dataset
attribution = (
    papers.join(delta, "paper_no")
    .join(poisson, "paper_no")
    .withColumn(
        "verdict",
        F.when(F.col("delta_pred") == F.col("poisson_pred"), F.col("poisson_pred")).otherwise(F.lit("UNCERTAIN")),
    )
    .withColumn(
        "delta_margin",
        F.round(F.abs(F.col("delta_hamilton") - F.col("delta_madison")), 3),
    )
    .orderBy("paper_no")
)
attribution = attribution.select(
    "paper_no", "reference_author", "status", "n_tokens",
    *[F.round(f"delta_{a.lower()}", 3).alias(f"delta_{a.lower()}") for a in CANDIDATES],
    "delta_margin", "delta_pred",
    F.round("llr_madison_vs_hamilton", 2).alias("llr_madison_vs_hamilton"), "log10_odds_madison", "poisson_pred",
    "verdict",
).cache()
attribution.write.mode("overwrite").parquet(f"{GOLD}/attribution")
attribution.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD}/attribution_csv")

print("\n=== disputed and joint essays ===")
attribution.where("status <> 'known'").show(20)

# ---------------------------------------------------------------- metrics
known = attribution.where("status = 'known'")
metrics = spark.createDataFrame(
    [
        ("burrows_delta_70fw", "HAMILTON/MADISON/JAY",
         known.where("delta_pred = reference_author").count(), known.count()),
        ("poisson_markers", "HAMILTON/MADISON",
         known.where("reference_author <> 'JAY' and poisson_pred = reference_author").count(),
         known.where("reference_author <> 'JAY'").count()),
    ],
    "method string, candidates string, correct long, total long",
).withColumn("loo_accuracy", F.round(F.col("correct") / F.col("total"), 4))
metrics = metrics.unionByName(
    attribution.where("status = 'disputed'").select(
        F.lit("disputed_to_madison").alias("method"),
        F.lit("both methods agree").alias("candidates"),
        F.sum((F.col("verdict") == "MADISON").cast("long")).alias("correct"),
        F.count("*").alias("total"),
    ).withColumn("loo_accuracy", F.round(F.col("correct") / F.col("total"), 4))
)
metrics.write.mode("overwrite").parquet(f"{GOLD}/metrics")
metrics.show(truncate=False)

print("known essays misattributed by Delta (leave-one-out):")
known.where("delta_pred <> reference_author").select("paper_no", "reference_author", "delta_pred", "delta_margin").show()

# ---------------------------------------------------------------- marker summary
grp = F.when(F.col("status") == "known", F.col("reference_author")).otherwise(F.upper("status"))
summary = (
    rates.where(F.col("word").isin("upon", "whilst", "while", "there", "on", "by", "enough", "although", "both", "also"))
    .withColumn("group", grp)
    .groupBy("group", "word")
    .agg(
        F.round(F.sum("n") * 1000.0 / F.sum("n_tokens"), 3).alias("rate_per_1000"),
        F.sum((F.col("n") > 0).cast("int")).alias("essays_using_it"),
        F.count("*").alias("essays"),
    )
    .orderBy("word", "group")
)
summary.write.mode("overwrite").parquet(f"{GOLD}/marker_summary")
summary.groupBy("word").pivot("group").agg(F.first("rate_per_1000")).orderBy("word").show()

print(f"[{datetime.now():%F %T}] done in {time.time() - t0:.1f}s")
spark.stop()
