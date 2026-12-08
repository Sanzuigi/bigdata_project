"""Silver layer: split the raw Gutenberg books into essays, clean them and tokenize them.

Outputs (parquet):
  silver/papers        one row per essay and per edition (metadata + cleaned body)
  silver/tokens        one row per word
  silver/quality       data quality checks (what we found and how many rows)
  silver/edition_diff  pg1404 vs pg18, essay by essay
"""
import time
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import BRONZE, SILVER, get_spark, to_roman

t0 = time.time()
spark = get_spark("federalist-01-silver")
print(f"[{datetime.now():%F %T}] spark {spark.version} | master={spark.sparkContext.master}")

# ---------------------------------------------------------------- read bronze
raw = (
    spark.read.text([f"{BRONZE}/gutenberg/{e}.txt" for e in ("pg1404", "pg18")], wholetext=True)
    .withColumn("edition", F.regexp_extract(F.input_file_name(), r"(pg\d+)\.txt", 1))
    .withColumn("raw_chars", F.length("value"))
)
raw.select("edition", "raw_chars").show()

# remove the Gutenberg licence header/footer and normalise line endings
book = raw.withColumn("value", F.regexp_replace("value", "\r\n", "\n")).withColumn(
    "body",
    F.regexp_extract(
        "value",
        r"(?s)\*\*\* START OF THE PROJECT GUTENBERG EBOOK[^\n]*\n(.*)\*\*\* END OF THE PROJECT GUTENBERG EBOOK",
        1,
    ),
)

# the two editions do not use the same headings:
#   pg1404 -> "FEDERALIST No. 10"
#   pg18   -> "THE FEDERALIST.\nNo. X."
# both are replaced by one marker, then we split on it
marked = F.regexp_replace(F.col("body"), r"\nFEDERALIST No\. (\d+)[ \t]*\n", "\n@@PAPER $1@@\n")
marked = F.regexp_replace(marked, r"\nTHE FEDERALIST\.[ \t]*\nNo\. ([IVXLC]+)\.[ \t]*\n", "\n@@PAPER $1@@\n")

chunks = (
    book.select("edition", F.posexplode(F.split(marked, "@@PAPER ")).alias("pos", "chunk"))
    .where("pos > 0")  # pos 0 is the table of contents / title page
    .withColumn("paper_id", F.regexp_extract("chunk", r"^([0-9IVXLC]+)@@", 1))
    .withColumn("text", F.regexp_replace("chunk", r"^[0-9IVXLC]+@@", ""))
)

roman = spark.createDataFrame([(to_roman(i), i) for i in range(1, 100)], "roman string, roman_no int")
chunks = (
    chunks.join(F.broadcast(roman), chunks.paper_id == roman.roman, "left")
    .withColumn("paper_no", F.when(F.col("paper_id").rlike("^[0-9]+$"), F.col("paper_id").cast("int")).otherwise(F.col("roman_no")))
    .drop("roman", "roman_no")
)

# same essay number can appear twice (pg18 has two versions of No. 70): keep the first one
w = Window.partitionBy("edition", "paper_no").orderBy("pos")
chunks = chunks.withColumn("occurrence", F.row_number().over(w))

# ---------------------------------------------------------------- metadata
LABEL_RE = r"\n(HAMILTON OR MADISON|HAMILTON AND MADISON|MADISON, with HAMILTON|HAMILTON|MADISON|JAY)[ \t]*\n"
papers = (
    chunks.withColumn("title", F.regexp_extract("text", r"^\s*(?:\(There are[^\n]*\)\s*)?([^\n]+)", 1))
    .withColumn("venue", F.regexp_extract("text", r"\n((?:For|From) the [^\n.]+)", 1))
    .withColumn("label_raw", F.regexp_extract("text", LABEL_RE, 1))
    .withColumn(
        "label_author",
        F.when(F.col("label_raw") == "", None)
        .when(F.col("label_raw").isin("HAMILTON AND MADISON", "MADISON, with HAMILTON"), "HAMILTON_AND_MADISON")
        .when(F.col("label_raw") == "HAMILTON OR MADISON", "HAMILTON_OR_MADISON")
        .otherwise(F.col("label_raw")),
    )
    .withColumn("has_salutation", F.col("text").contains("To the People of the State of New York"))
    .withColumn("has_signature", F.col("text").rlike(r"\n\s*PUBLIUS"))
    .withColumn("n_footnote_markers", F.size(F.split("text", r"\[\d+\]")) - 1)
    .withColumn("n_variant_markers", F.size(F.split("text", r"\(E1\)")) - 1)
)

# body = what is between the salutation and the PUBLIUS signature (footnotes are after it)
body = F.when(
    F.col("has_salutation"),
    F.regexp_extract("text", r"(?s)To the People of the State of New York[:.]?\s*(.*)", 1),
).otherwise(F.regexp_extract("text", r"(?s)" + LABEL_RE + r"(.*)", 2))
body = F.regexp_replace(body, r"(?s)\n\s*PUBLIUS\.?.*$", "")
# pg1404 prints both versions of some paragraphs: "(first version)(E1) (second version)(E1)".
# We keep the first one, otherwise these words are counted twice
body = F.regexp_replace(body, r"(?s)\)\(E1\)\s*\(.*?\)\(E1\)", ")")
body = F.regexp_replace(body, r"\(E1\)", "")
body = F.regexp_replace(body, r"\n \[\d+\][^\n]*", "")  # footnote lines, if any were left
body = F.regexp_replace(body, r"\[\d+\]", "")  # inline markers
papers = papers.withColumn("body", F.trim(body))

clean = F.trim(F.regexp_replace(F.lower("body"), r"[^a-z]+", " "))
papers = papers.withColumn("tokens", F.split(clean, " ")).withColumn("n_tokens", F.size("tokens"))
papers = papers.cache()

(
    papers.drop("chunk", "text", "tokens", "paper_id")
    .write.mode("overwrite")
    .partitionBy("edition")
    .parquet(f"{SILVER}/papers")
)

tokens = papers.where("occurrence = 1").select(
    "edition", "paper_no", F.posexplode("tokens").alias("position", "token")
)
tokens.write.mode("overwrite").partitionBy("edition").parquet(f"{SILVER}/tokens")

# ---------------------------------------------------------------- data quality
ref = spark.read.csv(f"{BRONZE}/reference/authorship_reference.csv", header=True, inferSchema=True)
p1 = papers.where("occurrence = 1").join(ref, "paper_no", "left")

checks = [
    ("essays_found", papers.groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("duplicate_essay_number", papers.where("occurrence > 1").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("missing_salutation", papers.where("not has_salutation").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("missing_publius_signature", papers.where("not has_signature").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("essays_with_footnote_markers", papers.where("n_footnote_markers > 0").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("paragraph_printed_twice", papers.where("n_variant_markers > 0").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("footnote_markers_total", papers.groupBy("edition").agg(F.sum("n_footnote_markers").alias("affected_rows"))),
    ("missing_author_label", p1.where("label_author is null").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
    ("label_disagrees_with_reference", p1.where("label_author <> reference_author").groupBy("edition").count().withColumnRenamed("count", "affected_rows")),
]
examples = {
    "duplicate_essay_number": papers.where("occurrence > 1"),
    "missing_salutation": papers.where("not has_salutation"),
    "missing_publius_signature": papers.where("not has_signature"),
    "missing_author_label": p1.where("label_author is null"),
    "label_disagrees_with_reference": p1.where("label_author <> reference_author"),
    "essays_with_footnote_markers": papers.where("n_footnote_markers > 0"),
    "paragraph_printed_twice": papers.where("n_variant_markers > 0"),
}
quality = None
for name, df in checks:
    df = df.select(F.lit(name).alias("check"), "edition", F.col("affected_rows").cast("long"))
    if name in examples:
        ex = examples[name].groupBy("edition").agg(
            F.concat_ws(",", F.array_sort(F.collect_set("paper_no")).cast("array<string>")).alias("essays")
        )
        df = df.join(ex, "edition", "left")
    else:
        df = df.withColumn("essays", F.lit(None).cast("string"))
    quality = df if quality is None else quality.unionByName(df)

quality = quality.orderBy("check", "edition")
quality.write.mode("overwrite").parquet(f"{SILVER}/quality")
quality.show(50, truncate=60)

# ---------------------------------------------------------------- edition comparison
a = p1.where("edition = 'pg1404'").select("paper_no", F.col("n_tokens").alias("tokens_pg1404"), F.col("label_author").alias("label_pg1404"))
b = p1.where("edition = 'pg18'").select("paper_no", F.col("n_tokens").alias("tokens_pg18"), F.col("label_author").alias("label_pg18"))
diff = (
    a.join(b, "paper_no", "full")
    .join(ref, "paper_no", "left")
    .withColumn("token_diff", F.col("tokens_pg1404") - F.col("tokens_pg18"))
    .withColumn("token_diff_pct", F.round(100 * F.abs(F.col("token_diff")) / F.col("tokens_pg1404"), 2))
    .orderBy("paper_no")
)
diff.write.mode("overwrite").parquet(f"{SILVER}/edition_diff")
diff.orderBy(F.desc("token_diff_pct")).show(10)
diff.agg(
    F.count("*").alias("essays"),
    F.round(F.avg("token_diff_pct"), 2).alias("avg_diff_pct"),
    F.max("token_diff_pct").alias("max_diff_pct"),
    F.sum((F.col("label_pg1404") != F.col("label_pg18")).cast("int")).alias("label_conflicts"),
).show()

print(f"[{datetime.now():%F %T}] tokens written: {tokens.count()} | done in {time.time() - t0:.1f}s")
spark.stop()
