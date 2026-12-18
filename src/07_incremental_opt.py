import os, io, time, shutil, statistics, contextlib
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, ROOT

spark = get_spark("incremental_opt")
D = lambda n: os.path.join(ROOT, "data", "delta", n)
PLANS = os.path.join(ROOT, "docs", "plans"); os.makedirs(PLANS, exist_ok=True)
silver = spark.read.format("delta").load(D("silver_inspections"))
INC, GINC = D("inc_silver"), D("inc_gold_year")
for p in (INC, GINC): shutil.rmtree(p, ignore_errors=True)

BATCHES = [(1, "2010-01-01", "2022-12-31"), (2, "2023-01-01", "2024-12-31"),
           (3, "2025-01-01", "2025-12-31"), (4, "2026-01-01", "2026-12-31")]

def process(bid, lo, hi):
    t0 = time.perf_counter()
    b = (silver.filter((F.col("inspection_date") >= lo) & (F.col("inspection_date") <= hi))
               .withColumn("_batch_id", F.lit(bid)))
    n = b.count()
    if not os.path.exists(INC):
        b.write.format("delta").partitionBy("inspection_year").save(INC)
        ins, upd = n, 0
    else:
        (DeltaTable.forPath(spark, INC).alias("t")
           .merge(b.alias("s"), "t.inspection_id = s.inspection_id AND t.inspection_year = s.inspection_year")
           .whenMatchedUpdateAll(condition="s._silver_ts > t._silver_ts")
           .whenNotMatchedInsertAll().execute())
        m = DeltaTable.forPath(spark, INC).history(1).select("operationMetrics").collect()[0][0]
        ins, upd = int(m.get("numTargetRowsInserted", 0)), int(m.get("numTargetRowsUpdated", 0))
    inc = spark.read.format("delta").load(INC)
    y0, y1 = int(lo[:4]), int(hi[:4])
    g = (inc.filter((F.col("inspection_year") >= y0) & (F.col("inspection_year") <= y1)).groupBy("inspection_year")
           .agg(F.count("*").alias("inspections"), F.sum(F.col("is_scored").cast("int")).alias("scored"),
                F.sum(F.col("is_fail").cast("int")).alias("fails"))
           .withColumn("fail_rate_pct", F.round(100 * F.col("fails") / F.col("scored"), 2))
           .withColumn("_gold_batch", F.lit(bid)))
    w = g.write.format("delta").mode("overwrite")
    if not os.path.exists(GINC): w.save(GINC)
    else: w.option("replaceWhere", f"inspection_year >= {y0} AND inspection_year <= {y1}").save(GINC)
    total, dist = inc.count(), inc.select("inspection_id").distinct().count()
    print(f"batch {bid} [{lo}..{hi}] rows_in={n:>7} inserted={ins:>7} updated={upd:>5} "
          f"table_rows={total:>7} distinct_ids={dist:>7} time={time.perf_counter()-t0:5.1f}s", flush=True)

print("=== INC A: INITIAL LOAD AND INCREMENTAL BATCHES ===")
for b in BATCHES: process(*b)

print("\n=== INC B: RERUN OF BATCHES 3 AND 2 (IDEMPOTENCY) ===")
for b in (BATCHES[2], BATCHES[1]): process(*b)
inc = spark.read.format("delta").load(INC)
n_inc, n_dist, n_sil = inc.count(), inc.select("inspection_id").distinct().count(), silver.count()
print(f"Silver rows={n_sil} | incremental table rows={n_inc} | distinct IDs={n_dist} | duplicates={n_inc - n_dist}")
gsum = spark.read.format("delta").load(GINC).agg(F.sum("inspections")).collect()[0][0]
print(f"Incremental gold table total inspections={gsum} (matches silver: {gsum == n_sil})")
DeltaTable.forPath(spark, INC).history().select(
    "version", "operation", F.col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
    F.col("operationMetrics")["numTargetRowsUpdated"].alias("updated")).show()

# ---------------- Optimization experiments ----------------
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
results = []

def plan_text(df, name):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    txt = buf.getvalue(); open(f"{PLANS}/{name}.txt", "w").write(txt); return txt

KEY = ("PartitionFilters", "PushedFilters", "InMemoryTableScan", "Join", "BroadcastExchange", "Exchange hashpartitioning")
def key_lines(label, txt):
    print(f"  [{label}]")
    for ln in txt.splitlines():
        if any(k in ln for k in KEY): print("     ", ln.strip()[:190])

def timed(f, runs=3):
    f()  # warm-up run, discarded
    ts = []
    for _ in range(runs):
        t = time.perf_counter(); f(); ts.append(time.perf_counter() - t)
    return ts

print("\n=== OPT A: PARTITION PRUNING (partitioned vs unpartitioned Delta) ===")
flat = D("silver_flat"); shutil.rmtree(flat, ignore_errors=True)
silver.repartition(8).write.format("delta").save(flat)   # rows shuffled so files mix all years
spark.read.format("delta").load(flat).createOrReplaceTempView("flat_t")
silver.createOrReplaceTempView("part_t")
qa = ("SELECT results, COUNT(*) AS n, ROUND(AVG(violation_count),2) AS avg_viol FROM {t} "
      "WHERE inspection_year = 2025 GROUP BY results ORDER BY n DESC")
tb = timed(lambda: spark.sql(qa.format(t="flat_t")).collect())
ta = timed(lambda: spark.sql(qa.format(t="part_t")).collect())
mb, ma = statistics.median(tb), statistics.median(ta)
print(f"Before (unpartitioned): runs={[round(x,2) for x in tb]} median={mb:.2f}s")
print(f"After  (partitioned by inspection_year): runs={[round(x,2) for x in ta]} median={ma:.2f}s | speedup {mb/ma:.1f}x")
key_lines("plan before", plan_text(spark.sql(qa.format(t="flat_t")), "opt_pruning_before"))
key_lines("plan after", plan_text(spark.sql(qa.format(t="part_t")), "opt_pruning_after"))
results.append(("Partition pruning", mb, ma))

print("\n=== OPT B: CACHING ===")
silver.select("inspection_id", "facility_type", "risk_level", "results", "is_fail", "inspection_year",
              "violation_count").createOrReplaceTempView("narrow_t")
QB = ["SELECT facility_type, COUNT(*) n, ROUND(100*AVG(CAST(is_fail AS INT)),2) fr FROM narrow_t GROUP BY facility_type ORDER BY n DESC",
      "SELECT risk_level, results, COUNT(*) n FROM narrow_t GROUP BY risk_level, results ORDER BY n DESC",
      "SELECT inspection_year, COUNT(*) n, ROUND(AVG(violation_count),2) av FROM narrow_t GROUP BY inspection_year ORDER BY inspection_year"]
def run_all(): [spark.sql(q).collect() for q in QB]
tb = timed(run_all)
t0 = time.perf_counter(); spark.sql("CACHE TABLE narrow_t"); tc = time.perf_counter() - t0
ta = timed(run_all)
mb, ma = statistics.median(tb), statistics.median(ta)
print(f"Before (no cache), 3 queries: runs={[round(x,2) for x in tb]} median={mb:.2f}s")
print(f"Cache materialization (one-time cost): {tc:.2f}s")
print(f"After  (cached), 3 queries: runs={[round(x,2) for x in ta]} median={ma:.2f}s | speedup {mb/ma:.1f}x")
key_lines("plan after (cached)", plan_text(spark.sql(QB[0]), "opt_cache_after"))
spark.sql("UNCACHE TABLE narrow_t")
key_lines("plan before (not cached)", plan_text(spark.sql(QB[0]), "opt_cache_before"))
results.append(("Caching", mb, ma))

print("\n=== OPT C: BROADCAST JOIN ===")
spark.read.format("delta").load(D("silver_violations")).createOrReplaceTempView("viol_t")
spark.sql("SELECT violation_code, MAX(violation_desc) AS violation_desc FROM viol_t GROUP BY violation_code").createOrReplaceTempView("dim_t")
print("Small dimension rows:", spark.sql("SELECT * FROM dim_t").count(), "| large side rows:", spark.sql("SELECT * FROM viol_t").count())
qc = ("SELECT {h} d.violation_code, d.violation_desc, COUNT(*) AS n FROM viol_t v JOIN dim_t d "
      "ON v.violation_code = d.violation_code GROUP BY d.violation_code, d.violation_desc ORDER BY n DESC LIMIT 10")
tb = timed(lambda: spark.sql(qc.format(h="")).collect())
ta = timed(lambda: spark.sql(qc.format(h="/*+ BROADCAST(d) */")).collect())
mb, ma = statistics.median(tb), statistics.median(ta)
print(f"Before (sort-merge join): runs={[round(x,2) for x in tb]} median={mb:.2f}s")
print(f"After  (broadcast join):  runs={[round(x,2) for x in ta]} median={ma:.2f}s | speedup {mb/ma:.1f}x")
key_lines("plan before", plan_text(spark.sql(qc.format(h="")), "opt_join_before"))
key_lines("plan after", plan_text(spark.sql(qc.format(h="/*+ BROADCAST(d) */")), "opt_join_after"))
results.append(("Broadcast join", mb, ma))

print("\n=== OPT SUMMARY ===")
print(f"{'technique':22s}{'before (s)':>12s}{'after (s)':>12s}{'speedup':>10s}")
for n, b, a in results: print(f"{n:22s}{b:>12.2f}{a:>12.2f}{b/a:>9.1f}x")
print("ALL_DONE")
