import os, time, statistics
from pyspark.sql import functions as F
from common import get_spark, ROOT

spark = get_spark("opt_pruning_rerun")
spark.conf.set("spark.sql.adaptive.enabled", "false")
D = lambda n: os.path.join(ROOT, "data", "delta", n)
part = spark.read.format("delta").load(D("silver_inspections"))
flat = spark.read.format("delta").load(D("silver_flat"))
part.createOrReplaceTempView("part_t"); flat.createOrReplaceTempView("flat_t")
q = ("SELECT results, COUNT(*) AS n, ROUND(AVG(violation_count),2) AS avg_viol FROM {t} "
     "WHERE inspection_year = 2025 GROUP BY results ORDER BY n DESC")

print("=== OPT A2: PARTITION PRUNING RERUN (fresh session, interleaved runs) ===")
for name, df in [("unpartitioned", flat), ("partitioned", part)]:
    tot = df.select(F.input_file_name()).distinct().count()
    hit = df.filter("inspection_year = 2025").select(F.input_file_name()).distinct().count()
    print(f"{name:14s} total files={tot:3d} | files read for inspection_year=2025: {hit:3d}")

for _ in range(2):
    for t in ("flat_t", "part_t"): spark.sql(q.format(t=t)).collect()
runs = {"flat_t": [], "part_t": []}
for _ in range(7):
    for t in ("flat_t", "part_t"):
        t0 = time.perf_counter(); spark.sql(q.format(t=t)).collect(); runs[t].append(time.perf_counter() - t0)
mb, ma = statistics.median(runs["flat_t"]), statistics.median(runs["part_t"])
print("Before (unpartitioned) runs:", [round(x, 2) for x in runs["flat_t"]], f"median={mb:.2f}s")
print("After  (partitioned)   runs:", [round(x, 2) for x in runs["part_t"]], f"median={ma:.2f}s | speedup {mb/ma:.1f}x")
print("ALL_DONE")
