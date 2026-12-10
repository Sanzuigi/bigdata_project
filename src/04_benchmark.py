"""Measurements behind our technical choices (run after 01 and 02).

  A. engine:  same job (raw text -> word counts per essay) with Spark, DuckDB and pandas
  B. format:  size of silver/tokens written as CSV, JSON and Parquet
  C. method:  leave-one-out accuracy of Delta with other word lists

Results are printed and saved to gold/benchmarks/.
"""
import re
import statistics
import time
from datetime import datetime

import duckdb
import pandas as pd
from pyspark.sql import functions as F

from common import BRONZE, CANDIDATES, GOLD, ROOT, SILVER, get_spark, read_words

RUNS = 5
spark = get_spark("federalist-04-benchmark")
sc = spark.sparkContext
print(f"[{datetime.now():%F %T}] spark {spark.version} | master={sc.master} | parallelism={sc.defaultParallelism}")
FW = read_words("function_words.txt")
results = []


def timed(label, fn):
    fn()  # warm-up, not counted
    ts = []
    for _ in range(RUNS):
        t = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t)
    med = statistics.median(ts)
    results.append(("A_engine", label, round(med, 3), "seconds (median of %d)" % RUNS))
    print(f"{label:<28} median {med:.3f}s  runs={[round(x, 3) for x in ts]}")


# ---------------------------------------------------------------- A. engines
raw_text = spark.read.text(f"{BRONZE}/gutenberg/pg1404.txt", wholetext=True).first()[0]


def essays_python(txt):
    body = txt.split("*** START OF THE PROJECT GUTENBERG EBOOK")[1].split("*** END OF THE PROJECT GUTENBERG EBOOK")[0]
    parts = re.split(r"^FEDERALIST No\. (\d+)\s*$", body, flags=re.M)
    out = []
    for i in range(1, len(parts), 2):
        t = parts[i + 1].split("To the People of the State of New York")[-1]
        t = re.split(r"\n\s*PUBLIUS", t)[0]
        t = re.sub(r"(?s)\)\(E1\)\s*\(.*?\)\(E1\)", ")", t).replace("(E1)", "")
        out.append((int(parts[i]), t))
    return out


essays = essays_python(raw_text)
fw_set = set(FW)


def run_spark():
    df = spark.read.text(f"{BRONZE}/gutenberg/pg1404.txt", wholetext=True)
    marked = F.regexp_replace("value", r"\nFEDERALIST No\. (\d+)[ \t]*\n", "\n@@PAPER $1@@\n")
    (
        df.select(F.posexplode(F.split(marked, "@@PAPER ")).alias("pos", "c"))
        .where("pos > 0")
        .select(F.regexp_extract("c", r"^(\d+)@@", 1).alias("p"), F.explode(F.split(F.lower("c"), "[^a-z]+")).alias("w"))
        .where(F.col("w").isin(FW))
        .groupBy("p", "w")
        .count()
        .collect()
    )


def run_duckdb():
    con = duckdb.connect(config={"threads": 2, "memory_limit": "256MB"})  # same limits as the pod
    con.register("e", pd.DataFrame(essays, columns=["p", "txt"]))
    con.sql(
        f"""select p, w, count(*) from (
              select p, unnest(regexp_split_to_array(lower(txt), '[^a-z]+')) as w from e)
            where w in ({",".join("'" + w + "'" for w in FW)}) group by 1, 2"""
    ).fetchall()


def run_pandas():
    df = pd.DataFrame(essays, columns=["p", "txt"])
    df["w"] = df["txt"].str.lower().str.split(r"[^a-z]+", regex=True)
    # drop the text before explode: pandas 3 stores strings with Arrow and copies the whole
    # essay for every word (~2.5 GB), which got the pod OOM-killed twice
    df = df.drop(columns="txt").explode("w")
    df[df["w"].isin(fw_set)].groupby(["p", "w"]).size()


timed(f"spark ({sc.master})", run_spark)
timed("duckdb (single process)", run_duckdb)
timed("pandas (single process)", run_pandas)

# ---------------------------------------------------------------- B. formats
tokens = spark.read.parquet(f"{SILVER}/tokens")
n_rows = tokens.count()
jvm = sc._jvm
conf = sc._jsc.hadoopConfiguration()
for fmt in ["csv", "json", "parquet"]:
    path = f"{ROOT}/benchmark/tokens_{fmt}"
    t = time.perf_counter()
    tokens.coalesce(1).write.mode("overwrite").format(fmt).option("header", True).save(path)
    w_s = time.perf_counter() - t
    p = jvm.org.apache.hadoop.fs.Path(path)
    size = p.getFileSystem(conf).getContentSummary(p).getLength()
    t = time.perf_counter()
    spark.read.format(fmt).option("header", True).load(path).groupBy("token").count().collect()
    r_s = time.perf_counter() - t
    results.append(("B_format", fmt, round(size / 1024, 1), f"KiB for {n_rows} rows | write {w_s:.2f}s | read+agg {r_s:.2f}s"))
    print(f"{fmt:<8} {size / 1024:>9.1f} KiB  write {w_s:.2f}s  read+agg {r_s:.2f}s")

# ---------------------------------------------------------------- C. word lists for Delta
pdf = tokens.where("edition = 'pg1404'").groupBy("paper_no", "token").count().toPandas()
ref = spark.read.csv(f"{BRONZE}/reference/authorship_reference.csv", header=True, inferSchema=True).toPandas()
mat = pdf.pivot_table(index="paper_no", columns="token", values="count", fill_value=0)
rel = mat.div(mat.sum(axis=1), axis=0) * 1000
ref = ref.set_index("paper_no").loc[rel.index]
train = ref.index[(ref.status == "known") & ref.reference_author.isin(CANDIDATES)]


def delta_accuracy(cols):
    x = rel[cols]
    zz = (x - x.loc[train].mean()) / x.loc[train].std(ddof=0)
    ok = 0
    for p in train:
        d = {}
        for a in CANDIDATES:
            ps = [q for q in train if ref.at[q, "reference_author"] == a and q != p]
            d[a] = (zz.loc[p] - zz.loc[ps].mean()).abs().mean()
        ok += min(d, key=d.get) == ref.at[p, "reference_author"]
    dis = ref.index[ref.status == "disputed"]
    mad = 0
    for p in dis:
        d = {a: (zz.loc[p] - zz.loc[[q for q in train if ref.at[q, "reference_author"] == a]].mean()).abs().mean() for a in CANDIDATES}
        mad += min(d, key=d.get) == "MADISON"
    return ok, len(train), mad, len(dis)


mfw = rel.loc[train].mean().sort_values(ascending=False)
for label, cols in [
    ("mosteller_wallace_70", [w for w in FW if w in rel.columns]),
    ("top_30_frequent", list(mfw.index[:30])),
    ("top_150_frequent", list(mfw.index[:150])),
    ("top_500_frequent", list(mfw.index[:500])),
]:
    ok, n, mad, nd = delta_accuracy(cols)
    results.append(("C_wordlist", label, round(ok / n, 4), f"LOO {ok}/{n} known | disputed->Madison {mad}/{nd}"))
    print(f"{label:<22} LOO {ok}/{n} = {ok / n:.3f} | disputed -> Madison {mad}/{nd}")

out = spark.createDataFrame(results, "experiment string, variant string, value double, unit string")
out.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD}/benchmarks")
out.show(truncate=False)
print(f"[{datetime.now():%F %T}] benchmark done")
spark.stop()
