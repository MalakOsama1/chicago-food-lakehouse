import os
from pyspark.sql import functions as F, Window
from common import get_spark, ROOT

spark = get_spark("silver")
D = lambda n: os.path.join(ROOT, "data", "delta", n)
VSPLIT = r"\s\|\s(?=\d+\.\s)"
clean_ws = lambda c: F.trim(F.regexp_replace(c, r"\s+", " "))
blank_null = lambda c: F.when(c == "", None).otherwise(c)

b = spark.read.format("delta").load(D("bronze"))
n_in = b.count()

# ---- Reject rules (invalid records go to quarantine) ----
reject = {
  "missing_inspection_id":   F.col("inspection_id").isNull(),
  "missing_inspection_date": F.col("inspection_date").isNull(),
  "missing_results":         F.col("results").isNull(),
  "future_inspection_date":  F.col("inspection_date") > F.current_date(),
  "coords_out_of_range":     F.col("latitude").isNotNull() &
        ~(F.col("latitude").between(41.6, 42.1) & F.col("longitude").between(-88.0, -87.4)),
}
flagged = b.withColumn("dq_reason", F.concat_ws(",", *[F.when(c, F.lit(n)) for n, c in reject.items()]))
bad  = flagged.filter(F.col("dq_reason") != "").withColumn("_quarantined_ts", F.current_timestamp())
good = flagged.filter(F.col("dq_reason") == "").drop("dq_reason")
bad.write.format("delta").mode("overwrite").save(D("quarantine"))
n_bad, n_good = bad.count(), good.count()

# ---- Warning rules (kept in Silver, but reported) ----
warn = {
  "risk_not_standard":    F.col("risk").isNull() | ~F.col("risk").rlike(r"^Risk [123]"),
  "facility_type_missing": F.col("facility_type").isNull(),
  "state_not_IL":         F.col("state").isNotNull() & (F.col("state") != "IL"),
  "city_not_chicago":     F.col("city").isNotNull() & (F.upper(F.trim(F.col("city"))) != "CHICAGO"),
  "no_coordinates":       F.col("latitude").isNull(),
}
def count_rules(df, rules):
    return df.agg(*[F.sum(F.when(c, 1).otherwise(0)).alias(n) for n, c in rules.items()]).collect()[0].asDict()
rf, wf = count_rules(b, reject), count_rules(good, warn)
rows  = [(n, "reject", int(rf[n] or 0), n_in) for n in reject]
rows += [(n, "warn",   int(wf[n] or 0), n_good) for n in warn]
dq = (spark.createDataFrame(rows, ["rule", "severity", "failed_rows", "total_rows"])
      .withColumn("pass_rate_pct", F.round(100 * (F.col("total_rows") - F.col("failed_rows")) / F.col("total_rows"), 3))
      .withColumn("checked_at", F.current_timestamp()))
dq.write.format("delta").mode("overwrite").save(D("dq_results"))

# ---- Deduplicate on inspection_id (keep latest ingest) ----
w = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc())
ranked = good.withColumn("_rn", F.row_number().over(w))
n_dups = ranked.filter("_rn > 1").count()
dedup = ranked.filter("_rn = 1").drop("_rn")

# ---- Transform ----
s = (dedup
  .withColumn("dba_name", clean_ws(F.col("dba_name")))
  .withColumn("aka_name", clean_ws(F.col("aka_name")))
  .withColumn("facility_type", F.coalesce(F.initcap(F.lower(blank_null(clean_ws(F.col("facility_type"))))), F.lit("Unknown")))
  .withColumn("risk_rank", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
  .withColumn("risk_level", F.when(F.col("risk_rank") == 1, "High").when(F.col("risk_rank") == 2, "Medium")
                             .when(F.col("risk_rank") == 3, "Low").otherwise("Unknown"))
  .withColumn("results", F.when(F.trim("results") == "Pass w/ Conditions", "Pass with Conditions").otherwise(F.trim("results")))
  .withColumn("is_scored", F.col("results").isin("Pass", "Fail", "Pass with Conditions"))
  .withColumn("is_fail", F.col("results") == "Fail")
  .withColumn("inspection_type", clean_ws(F.col("inspection_type")))
  .withColumn("city", F.upper(F.trim("city")))
  .withColumn("state", F.upper(F.trim("state")))
  .withColumn("zip", F.when(F.trim("zip").rlike(r"^\d{5}$"), F.trim("zip")))
  .withColumn("has_location", F.col("latitude").isNotNull())
  .withColumn("violation_count", F.when(F.col("violations").isNull(), 0).otherwise(F.size(F.split("violations", VSPLIT))))
  .withColumn("_silver_ts", F.current_timestamp())
  .drop("risk", "location"))
(s.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(D("silver_inspections")))

# ---- Parse violations: one row per violation ----
v_all = (s.filter(F.col("violations").isNotNull())
  .select("inspection_id", "inspection_date", "inspection_year",
          F.posexplode(F.split("violations", VSPLIT)).alias("violation_seq", "v")))
v_all = (v_all
  .withColumn("violation_code", F.regexp_extract("v", r"^\s*(\d+)\.", 1).cast("int"))
  .withColumn("_d1", F.trim(F.regexp_extract("v", r"(?s)^\s*\d+\.\s*(.*?)\s*-\s*Comments:", 1)))
  .withColumn("_d2", F.trim(F.regexp_extract("v", r"(?s)^\s*\d+\.\s*(.*)$", 1)))
  .withColumn("violation_desc", F.when(F.col("_d1") != "", F.col("_d1")).otherwise(F.col("_d2")))
  .withColumn("violation_comment", blank_null(F.trim(F.regexp_extract("v", r"(?s)Comments:\s*(.*)$", 1)))))
n_v_all = v_all.count()
v = v_all.filter(F.col("violation_code").isNotNull()).drop("v", "_d1", "_d2")
v.write.format("delta").mode("overwrite").save(D("silver_violations"))

# ================= REPORT OUTPUT =================
silver = spark.read.format("delta").load(D("silver_inspections"))
n_silver = silver.count()
print("=== SILVER A: RECONCILIATION AND DQ ===")
print(f"Bronze rows in            : {n_in}")
print(f"Quarantined (rejected)    : {n_bad}")
print(f"Duplicates removed        : {n_dups}")
print(f"Silver rows out           : {n_silver}")
print(f"Reconciles (in = out+bad+dups): {n_in == n_silver + n_bad + n_dups}")
dq.select("rule", "severity", "failed_rows", "total_rows", "pass_rate_pct").show(truncate=False)
print("Quarantine by reason:")
spark.read.format("delta").load(D("quarantine")).groupBy("dq_reason").count().show(truncate=False)

print("=== SILVER B: CLEANING EVIDENCE ===")
fk = F.lower(clean_ws(F.col("facility_type")))
merged = (good.filter(F.col("facility_type").isNotNull()).groupBy(fk.alias("key"))
  .agg(F.countDistinct("facility_type").alias("variants"), F.collect_set("facility_type").alias("raw_values"),
       F.count("*").alias("rows")).filter("variants > 1").orderBy(F.desc("rows")))
print("facility_type: raw distinct =", good.select("facility_type").distinct().count(),
      "| clean distinct =", silver.select("facility_type").distinct().count())
merged.show(8, truncate=90)
print("results after cleaning:"); silver.groupBy("results", "is_scored").count().orderBy(F.desc("count")).show(truncate=False)
print("risk_level:"); silver.groupBy("risk_level").count().orderBy(F.desc("count")).show()

print("=== SILVER C: SCHEMA AND PARSED VIOLATIONS ===")
silver.printSchema()
silver.select("inspection_id", "dba_name", "facility_type", "risk_level", "results",
              "inspection_date", "violation_count").show(5, truncate=35)
vv = spark.read.format("delta").load(D("silver_violations"))
print(f"Violation entries found: {n_v_all} | parsed with a code: {vv.count()} | "
      f"inspections with violations: {vv.select('inspection_id').distinct().count()}")
vv.select("inspection_id", "violation_seq", "violation_code", "violation_desc", "violation_comment").show(5, truncate=50)
