"""Independent check of the gold results, without Spark.

The raw book is read again from S3 with DuckDB, split with Python's own regex
engine (Spark uses Java's) and the counts are done in DuckDB SQL. Then we compare:

  - our recomputed numbers vs the Spark gold tables (same pipeline, other engine)
  - the Spark results vs what Mosteller & Wallace published in 1964 (outside source)

Usage:  python src/03_verify_duckdb.py           (on Onyxia, reads s3://$BUCKET/...)
        python src/03_verify_duckdb.py --local path/to/pg1404.txt path/to/attribution.csv
"""
import math
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import duckdb

REF_DIR = Path(__file__).resolve().parent / "reference"
MW = [w for w in (REF_DIR / "marker_words.txt").read_text().split() if w]

# like Spark, DuckDB sees the whole node (24 cores, ~500 GB) and not the 2 CPU / 2 GB of the pod,
# so we give it the real limits, otherwise the pod gets OOM-killed
con = duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})
local = "--local" in sys.argv

if local:
    raw_path, gold_path = sys.argv[sys.argv.index("--local") + 1 : sys.argv.index("--local") + 3]
    ref_path = str(REF_DIR / "authorship_reference.csv")
    gold = con.sql(f"select * from read_csv_auto('{gold_path}')")
else:
    bucket, prefix = os.environ["BUCKET"], os.environ.get("PREFIX", "bigdata_project")
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.sql(
        f"""CREATE SECRET onyxia (
              TYPE s3,
              KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
              SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
              SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
              ENDPOINT '{os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")}',
              REGION '{os.environ.get("AWS_DEFAULT_REGION", "us-east-1")}',
              URL_STYLE 'path')"""
    )
    root = f"s3://{bucket}/{prefix}"
    raw_path = f"{root}/bronze/gutenberg/pg1404.txt"
    ref_path = f"{root}/bronze/reference/authorship_reference.csv"
    gold = con.sql(f"select * from read_parquet('{root}/gold/attribution/*.parquet')")

print(f"[{datetime.now():%F %T}] duckdb {duckdb.__version__} | reading {raw_path}")
raw = con.sql(f"select content from read_text('{raw_path}')").fetchall()[0][0]

# ------------------------------------------------------------------ split with python re
body = raw.split("*** START OF THE PROJECT GUTENBERG EBOOK")[1].split("*** END OF THE PROJECT GUTENBERG EBOOK")[0]
parts = re.split(r"^FEDERALIST No\. (\d+)\s*$", body, flags=re.M)
rows = []
for i in range(1, len(parts), 2):
    no, text = int(parts[i]), parts[i + 1]
    text = text.split("To the People of the State of New York")[-1]
    text = re.split(r"\n\s*PUBLIUS", text)[0]
    # same rule as the Spark job: keep only the first version of the paragraphs printed twice
    text = re.sub(r"(?s)\)\(E1\)\s*\(.*?\)\(E1\)", ")", text).replace("(E1)", "")
    for tok in re.findall(r"[a-z]+", text.lower()):
        rows.append((no, tok))
print(f"essays: {len(parts) // 2} | tokens: {len(rows)}")

con.sql("create table tok(paper_no int, token varchar)")
con.executemany("insert into tok values (?, ?)", rows)
con.sql(f"create table ref as select * from read_csv_auto('{ref_path}')")

# ------------------------------------------------------------------ counts in SQL
upon = con.sql(
    """
    with per_paper as (
        select paper_no, count(*) as n_tokens, count(*) filter (where token = 'upon') as n_upon
        from tok group by paper_no)
    select r.reference_author as author,
           round(1000.0 * sum(n_upon) / sum(n_tokens), 2) as upon_per_1000,
           count(*) as essays
    from per_paper p join ref r using (paper_no)
    where r.status = 'known' or r.status = 'disputed'
    group by 1 order by 1
    """
)
upon.show()
upon_rate = dict((a, r) for a, r, _ in upon.fetchall())

# ------------------------------------------------------------------ poisson log-odds, plain python
K = len(MW)
counts = con.sql(
    f"""select paper_no, token, count(*) as n from tok
        where token in ({",".join("'" + w + "'" for w in MW)}) group by 1, 2"""
).fetchall()
ntok = dict(con.sql("select paper_no, count(*) from tok group by 1").fetchall())
author = dict(con.sql("select paper_no, reference_author from ref").fetchall())
status = dict(con.sql("select paper_no, status from ref").fetchall())
c = {}
for p, w, n in counts:
    c[(p, w)] = n


def rate(a, excl):
    ps = [p for p in ntok if status[p] == "known" and author[p] == a and p != excl]
    t = sum(ntok[p] for p in ps)
    return {w: (sum(c.get((p, w), 0) for p in ps) + 0.5) / (t + 0.5 * K) for w in MW}


def llr(p):
    excl = p if status[p] == "known" else None
    h, m = rate("HAMILTON", excl), rate("MADISON", excl)
    return sum(c.get((p, w), 0) * math.log(m[w] / h[w]) - ntok[p] * (m[w] - h[w]) for w in MW)


mine = {p: llr(p) for p in ntok}
spark = dict(gold.select("paper_no, llr_madison_vs_hamilton").fetchall())
spark_verdict = dict(gold.select("paper_no, verdict").fetchall())

# ------------------------------------------------------------------ checks
checks = []


def check(name, ok, detail):
    checks.append((name, "PASS" if ok else "FAIL", detail))


max_gap = max(abs(mine[p] - spark[p]) for p in spark)
check("same essays in raw text and gold", set(mine) == set(spark), f"{len(mine)} vs {len(spark)}")
check("poisson log-odds DuckDB == Spark", max_gap < 0.05, f"max gap {max_gap:.4f} nats over {len(spark)} essays")
disputed = sorted(p for p in mine if status[p] == "disputed")
same_sign = all((mine[p] > 0) == (spark[p] > 0) for p in disputed)
check("disputed essays: same side in both engines", same_sign, f"{len(disputed)} essays")

# outside source: Mosteller & Wallace (1964), Inference and Disputed Authorship: The Federalist
# M&W used a Poisson / negative binomial model, so we compare with our Poisson score
# (the one recomputed here). The final verdict also needs Delta to agree, see the report for No. 55
mad = [p for p in disputed if mine[p] > 0]
check("M&W 1964: the 12 disputed essays are Madison's", len(mad) == 12, f"{len(mad)}/12 -> Madison (Poisson)")
both = [p for p in disputed if spark_verdict[p] == "MADISON"]
print(f"disputed essays where Delta and Poisson both say Madison: {len(both)}/12 "
      f"(not: {','.join(str(p) for p in disputed if p not in both) or 'none'})")
check("M&W 1964: Hamilton writes 'upon' ~3 times per 1000 words", abs(upon_rate["HAMILTON"] - 3) < 0.5, f"ours {upon_rate['HAMILTON']}")
ratio = upon_rate["HAMILTON"] / upon_rate["MADISON"]
check("M&W 1964: Hamilton uses 'upon' ~18x more than Madison", 10 < ratio < 30, f"ours {ratio:.1f}x")
weakest = min(disputed, key=lambda p: spark[p])
check("M&W 1964: No. 55 is the weakest Madison case", weakest == 55, f"weakest = No. {weakest}")
check("M&W 1964: No. 55 odds around 330:1", 100 < math.exp(spark[55]) < 1000, f"ours {math.exp(spark[55]):.0f}:1")
joint = sorted(p for p in mine if status[p] == "joint")
check("M&W 1964: the 3 joint essays lean Madison", all(spark[p] > 0 for p in joint), f"essays {joint}")

con.sql("create table checks(check_name varchar, result varchar, detail varchar)")
con.executemany("insert into checks values (?, ?, ?)", checks)
con.sql("select * from checks").show(max_width=200)

if not local:
    con.sql(f"copy checks to '{root}/gold/verification/checks.csv' (header)")
    print(f"written to {root}/gold/verification/checks.csv")

n_fail = sum(r == "FAIL" for _, r, _ in checks)
print(f"[{datetime.now():%F %T}] {len(checks) - n_fail}/{len(checks)} checks passed")
sys.exit(1 if n_fail else 0)
