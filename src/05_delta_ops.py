import os, shutil
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, ROOT

spark = get_spark("delta_ops")
D = lambda n: os.path.join(ROOT, "data", "delta", n)
T = D("silver_demo"); shutil.rmtree(T, ignore_errors=True)
TT = f"delta.`{T}`"
rd = lambda: spark.read.format("delta").load(T)

silver = spark.read.format("delta").load(D("silver_inspections")).filter("inspection_year = 2025")
init = silver.filter("inspection_date < '2025-07-01'")
late = silver.filter("inspection_date >= '2025-07-01'")

print("=== DELTA A: APPEND AND MERGE ===")
init.write.format("delta").save(T)
print("v0 initial load rows :", rd().count())
late.write.format("delta").mode("append").save(T)
print("v1 after APPEND rows :", rd().count(), f"(appended {late.count()})")

upd = late.limit(200).withColumn("violation_count", F.col("violation_count") + 1)
ins = late.limit(3).withColumn("inspection_id", F.col("inspection_id") + 90000000)
src = upd.unionByName(ins)
probe = upd.select("inspection_id").first()[0]
before = rd().filter(F.col("inspection_id") == probe).select("violation_count").first()[0]
(DeltaTable.forPath(spark, T).alias("t").merge(src.alias("s"), "t.inspection_id = s.inspection_id")
   .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
after = rd().filter(F.col("inspection_id") == probe).select("violation_count").first()[0]
print("v2 after MERGE rows  :", rd().count(), "(200 updated, 3 inserted)")
print(f"MERGE check, inspection_id {probe}: violation_count {before} -> {after}")

print("\n=== DELTA B: SCHEMA EVOLUTION AND CONSTRAINT ===")
new = (late.limit(100).withColumn("inspection_id", F.col("inspection_id") + 80000000)
           .withColumn("inspector_note", F.lit("reviewed")))
new.write.format("delta").mode("append").option("mergeSchema", "true").save(T)
print("v3 after schema evolution rows:", rd().count())
print("new column present:", "inspector_note" in rd().columns,
      "| rows with note:", rd().filter("inspector_note IS NOT NULL").count())
rd().select("inspection_id", "dba_name", "results", "inspector_note").show(3, truncate=30)

spark.sql(f"""ALTER TABLE {TT} ADD CONSTRAINT valid_results CHECK
  (results IN ('Pass','Fail','Pass with Conditions','Out of Business','No Entry','Not Ready','Business Not Located'))""")
print("v4 constraint added: valid_results")
spark.sql(f"SHOW TBLPROPERTIES {TT}").filter("key LIKE 'delta.constraints%'").show(truncate=False)
bad = silver.limit(1).withColumn("results", F.lit("Maybe"))
try:
    bad.write.format("delta").mode("append").save(T)
    print("ERROR: invalid row was accepted")
except Exception as e:
    print("Invalid row REJECTED:", type(e).__name__)
    print(str(e)[:260])
print("rows after rejected insert:", rd().count())

print("\n=== DELTA C: TIME TRAVEL AND HISTORY ===")
h = DeltaTable.forPath(spark, T).history()
vmax = h.agg(F.max("version")).first()[0]
for v in range(vmax + 1):
    n = spark.read.format("delta").option("versionAsOf", v).load(T).count()
    print(f"VERSION AS OF {v}: {n} rows")
ts = h.filter("version = 1").select(F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS")).first()[0]
print("TIMESTAMP AS OF", ts, "->", spark.read.format("delta").option("timestampAsOf", str(ts)).load(T).count(), "rows")
h.select("version", "operation", "operationMetrics").show(truncate=75)
