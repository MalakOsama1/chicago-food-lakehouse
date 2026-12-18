import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from common import get_spark, ROOT

spark = get_spark("gold")
D = lambda n: os.path.join(ROOT, "data", "delta", n)
FIG = os.path.join(ROOT, "report", "figures"); os.makedirs(FIG, exist_ok=True)
s = spark.read.format("delta").load(D("silver_inspections"))
v = spark.read.format("delta").load(D("silver_violations"))
scored = s.filter("is_scored")

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(D(name))

def bar(labels, vals, title, ylabel, fn, horizontal=False):
    fig, ax = plt.subplots(figsize=(9, 5))
    labels = [str(x)[:45] for x in labels]
    if horizontal:
        ax.barh(labels[::-1], vals[::-1], color="gray"); ax.set_xlabel(ylabel)
    else:
        ax.bar(labels, vals, color="gray"); ax.set_ylabel(ylabel); plt.xticks(rotation=60, ha="right")
    ax.set_title(title); fig.tight_layout(); fig.savefig(os.path.join(FIG, fn), dpi=150); plt.close(fig)

def outcomes(df, *keys):
    return (df.groupBy(*keys).agg(
        F.count("*").alias("inspections"),
        F.sum(F.col("is_scored").cast("int")).alias("scored"),
        F.sum(F.col("is_fail").cast("int")).alias("fails"),
        F.sum((F.col("results") == "Pass with Conditions").cast("int")).alias("pass_cond"))
        .withColumn("fail_rate_pct", F.round(100 * F.col("fails") / F.col("scored"), 2))
        .withColumn("pass_cond_rate_pct", F.round(100 * F.col("pass_cond") / F.col("scored"), 2)))

# ---------------- KPIs ----------------
print("=== GOLD A: KPIS ===")
r = s.agg(
    F.count("*").alias("total"),
    F.sum(F.col("is_scored").cast("int")).alias("scored"),
    F.sum(F.col("is_fail").cast("int")).alias("fails"),
    F.sum((F.col("results") == "Pass with Conditions").cast("int")).alias("pwc"),
    F.sum((F.col("risk_level") == "High").cast("int")).alias("high"),
    F.sum(F.lower("inspection_type").contains("re-inspection").cast("int")).alias("reinsp"),
    F.sum(F.when(F.col("is_scored"), F.col("violation_count")).otherwise(0)).alias("viol_scored")).collect()[0]
kpis = [
 ("KPI1 Fail rate (% of scored inspections)",          100 * r["fails"] / r["scored"]),
 ("KPI2 Pass-with-conditions rate (% of scored)",      100 * r["pwc"] / r["scored"]),
 ("KPI3 Avg violations per scored inspection",         r["viol_scored"] / r["scored"]),
 ("KPI4 High-risk share (% of all inspections)",       100 * r["high"] / r["total"]),
 ("KPI5 Re-inspection share (% of all inspections)",   100 * r["reinsp"] / r["total"]),
 ("KPI6 Unscored inspection rate (% of all)",          100 * (r["total"] - r["scored"]) / r["total"]),
]
print(f"Total inspections: {r['total']} | scored: {r['scored']} | failed: {r['fails']}")
kdf = spark.createDataFrame([(n, float(round(x, 2))) for n, x in kpis], ["kpi", "value"])
save(kdf, "gold_kpi_summary"); kdf.show(truncate=False)

# ---------------- Outcomes ----------------
print("=== GOLD B: OUTCOMES BY TIME, RISK, FACILITY, LOCATION ===")
by_year = outcomes(s, "inspection_year").orderBy("inspection_year")
save(by_year, "gold_outcomes_by_year")
print("By year:")
by_year.select("inspection_year", "inspections", "scored", "fails", "fail_rate_pct", "pass_cond_rate_pct").show(20)
sm = s.withColumn("month", F.month("inspection_date"))
save(outcomes(sm, "inspection_year", "month"), "gold_outcomes_monthly")
print("By month of year (all years):")
outcomes(sm, "month").orderBy("month").select("month", "scored", "fails", "fail_rate_pct").show(12)
by_risk = outcomes(s, "risk_level").orderBy("risk_level"); save(by_risk, "gold_outcomes_by_risk")
print("By risk level:"); by_risk.select("risk_level", "inspections", "scored", "fails", "fail_rate_pct").show()
by_fac = outcomes(s, "facility_type"); save(by_fac, "gold_outcomes_by_facility")
top_fac = by_fac.filter("scored >= 1000").orderBy(F.desc("fail_rate_pct")).limit(10)
print("Top 10 facility types by fail rate (min 1000 scored inspections):")
top_fac.select("facility_type", "scored", "fails", "fail_rate_pct").show(truncate=False)
by_zip = outcomes(s.filter("zip IS NOT NULL"), "zip"); save(by_zip, "gold_outcomes_by_zip")
print("Top 10 ZIP codes by fail rate (min 500 scored inspections):")
by_zip.filter("scored >= 500").orderBy(F.desc("fail_rate_pct")).limit(10).select("zip", "scored", "fails", "fail_rate_pct").show()
print("Average violations by outcome:")
scored.groupBy("results").agg(F.count("*").alias("n"), F.round(F.avg("violation_count"), 2).alias("avg_violations")).orderBy(F.desc("avg_violations")).show(truncate=False)

# ---------------- Violations ----------------
print("=== GOLD C: COMMON VIOLATIONS AND FAILURE PATTERNS ===")
vj = v.join(s.select("inspection_id", "is_scored", "is_fail"), "inspection_id").filter("is_scored")
fail_total = scored.filter("is_fail").count(); pass_total = scored.filter(~F.col("is_fail")).count()
pat = (vj.groupBy("violation_code").agg(
        F.max("violation_desc").alias("violation_desc"), F.count("*").alias("occurrences"),
        F.countDistinct(F.when(F.col("is_fail"), F.col("inspection_id"))).alias("fail_insp"),
        F.countDistinct(F.when(~F.col("is_fail"), F.col("inspection_id"))).alias("pass_insp"))
       .withColumn("pct_of_failed", F.round(100 * F.col("fail_insp") / fail_total, 2))
       .withColumn("pct_of_passed", F.round(100 * F.col("pass_insp") / pass_total, 2))
       .withColumn("lift", F.round(F.col("pct_of_failed") / F.col("pct_of_passed"), 2)))
save(pat, "gold_violation_patterns")
short = lambda df: df.select("violation_code", F.substring("violation_desc", 1, 55).alias("description"),
                             "occurrences", "pct_of_failed", "pct_of_passed", "lift")
print(f"Scored inspections: failed={fail_total}, not failed={pass_total}")
print("Top 10 most frequent violations:"); short(pat.orderBy(F.desc("occurrences")).limit(10)).show(truncate=False)
top_fail = pat.orderBy(F.desc("pct_of_failed")).limit(10)
print("Top 10 violations in failed inspections (% of failed inspections containing it):")
short(top_fail).show(truncate=False)
print("Violations most associated with failure (lift = % of failed / % of passed, min 2000 occurrences):")
short(pat.filter("occurrences >= 2000").orderBy(F.desc("lift")).limit(10)).show(truncate=False)

# ---------------- Charts ----------------
yr = by_year.collect()
bar([x["inspection_year"] for x in yr], [x["fail_rate_pct"] for x in yr], "Fail rate by inspection year", "Fail rate (% of scored)", "chart01_fail_rate_by_year.png")
fc = top_fac.collect()
bar([x["facility_type"] for x in fc], [x["fail_rate_pct"] for x in fc], "Top 10 facility types by fail rate (min 1000 scored)", "Fail rate (%)", "chart02_fail_rate_by_facility.png", horizontal=True)
vc = top_fail.collect()
bar([f"{x['violation_code']}: {x['violation_desc']}" for x in vc], [x["pct_of_failed"] for x in vc], "Violations present in failed inspections", "% of failed inspections", "chart03_top_violations_failed.png", horizontal=True)
print("Charts saved:", sorted(f for f in os.listdir(FIG) if f.startswith("chart")))

print("=== GOLD D: GOLD TABLES ===")
for t in ["gold_kpi_summary", "gold_outcomes_by_year", "gold_outcomes_monthly", "gold_outcomes_by_risk",
          "gold_outcomes_by_facility", "gold_outcomes_by_zip", "gold_violation_patterns"]:
    print(f"{t:30s}{spark.read.format('delta').load(D(t)).count():>8} rows")
print("GOLD_DONE")
