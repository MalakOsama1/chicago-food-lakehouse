import os, io, time, statistics, contextlib
from pyspark.sql import functions as F
from common import get_spark, CSV_PATH, PARQUET_BASE, ROOT, SCHEMA

spark = get_spark("query_compare")
PLANS = os.path.join(ROOT, "docs", "plans")
os.makedirs(PLANS, exist_ok=True)

# Same logical data on both sides
csv_df = (spark.read.csv(CSV_PATH, header=True, schema=SCHEMA, multiLine=True,
                         escape='"', dateFormat="MM/dd/yyyy")
          .withColumn("inspection_year", F.year("inspection_date")))
csv_df.createOrReplaceTempView("csv_t")
spark.read.parquet(f"{PARQUET_BASE}/snappy").createOrReplaceTempView("pq_t")

QUERIES = {
 "q1_results_count": "SELECT results, COUNT(*) AS n FROM {t} GROUP BY results ORDER BY n DESC",
 "q2_fails_2024_by_facility": "SELECT facility_type, COUNT(*) AS fails FROM {t} WHERE results = 'Fail' AND inspection_year = 2024 GROUP BY facility_type ORDER BY fails DESC LIMIT 10",
 "q3_fail_rate_by_year_risk": "SELECT inspection_year, risk, COUNT(*) AS n, ROUND(100*AVG(CASE WHEN results='Fail' THEN 1 ELSE 0 END),2) AS fail_pct FROM {t} GROUP BY inspection_year, risk ORDER BY inspection_year, risk",
}

def timed(sql, runs=3):
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        ts.append(time.perf_counter() - t0)
    return ts

print("=== QUERY TIMING (seconds, 3 runs each) ===")
print(f"{'query':28s}{'CSV runs':26s}{'CSV med':9s}{'PQ runs':26s}{'PQ med':9s}speedup")
for name, q in QUERIES.items():
    c = timed(q.format(t="csv_t")); p = timed(q.format(t="pq_t"))
    cm, pm = statistics.median(c), statistics.median(p)
    print(f"{name:28s}{str([round(x,2) for x in c]):26s}{cm:<9.2f}{str([round(x,2) for x in p]):26s}{pm:<9.2f}{cm/pm:.1f}x")
    for fmt, t in [("csv", "csv_t"), ("parquet", "pq_t")]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            spark.sql(q.format(t=t)).explain("formatted")
        open(f"{PLANS}/{name[:2]}_{fmt}.txt", "w").write(buf.getvalue())

# ---------- Compression test ----------
def dsize(p):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(p)
               for f in fs if not f.startswith((".", "_")))

src = spark.read.parquet(f"{PARQUET_BASE}/snappy")
print("\n=== COMPRESSION TEST ===")
print(f"CSV size: {os.path.getsize(CSV_PATH)/1e6:.1f} MB")
print(f"{'codec':14s}{'size MB':10s}{'write s':10s}{'Q3 read median s':18s}")
for codec in ["uncompressed", "snappy", "gzip", "zstd"]:
    out = os.path.join(ROOT, "data", "parquet_cmp", codec)
    t0 = time.perf_counter()
    (src.write.mode("overwrite").partitionBy("inspection_year")
        .option("compression", codec).parquet(out))
    w = time.perf_counter() - t0
    spark.read.parquet(out).createOrReplaceTempView("cmp_t")
    r = statistics.median(timed(QUERIES["q3_fail_rate_by_year_risk"].format(t="cmp_t")))
    print(f"{codec:14s}{dsize(out)/1e6:<10.1f}{w:<10.2f}{r:<18.2f}")

print("\nPartition folders:", sorted(os.listdir(f"{PARQUET_BASE}/snappy")))
