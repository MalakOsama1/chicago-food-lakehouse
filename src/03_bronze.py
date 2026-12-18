import os
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, PARQUET_BASE, ROOT

spark = get_spark("bronze")
BRONZE = os.path.join(ROOT, "data", "delta", "bronze")

src = spark.read.parquet(f"{PARQUET_BASE}/snappy")
bronze = (src.withColumn("_ingest_ts", F.current_timestamp())
             .withColumn("_source_file", F.lit("food_inspections.csv"))
             .withColumn("_batch_id", F.lit(0)))
(bronze.write.format("delta").mode("overwrite")
       .partitionBy("inspection_year").save(BRONZE))

print("=== BRONZE ===")
b = spark.read.format("delta").load(BRONZE)
b.createOrReplaceTempView("bronze")
print("Bronze rows:", b.count())
b.printSchema()
DeltaTable.forPath(spark, BRONZE).history().select(
    "version", "timestamp", "operation", "operationMetrics").show(truncate=False)

print("=== PROFILE: null counts per column ===")
cols = [c for c in b.columns if not c.startswith("_")]
b.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).show(vertical=True)

print("=== PROFILE: results / risk values ===")
spark.sql("SELECT results, COUNT(*) n FROM bronze GROUP BY results ORDER BY n DESC").show(truncate=False)
spark.sql("SELECT risk, COUNT(*) n FROM bronze GROUP BY risk ORDER BY n DESC").show(truncate=False)

print("=== PROFILE: facility_type ===")
spark.sql("""SELECT COUNT(DISTINCT facility_type) raw_distinct,
                    COUNT(DISTINCT UPPER(TRIM(facility_type))) normalized_distinct
             FROM bronze""").show()
spark.sql("SELECT facility_type, COUNT(*) n FROM bronze GROUP BY facility_type ORDER BY n DESC LIMIT 12").show(truncate=False)

print("=== PROFILE: duplicate inspection_id ===")
spark.sql("""SELECT inspection_id, COUNT(*) n, MIN(dba_name) dba, MIN(inspection_date) d1, MAX(inspection_date) d2
             FROM bronze GROUP BY inspection_id HAVING COUNT(*) > 1""").show(truncate=False)

print("=== PROFILE: null inspection_date rows ===")
spark.sql("SELECT inspection_id, dba_name, results, inspection_type FROM bronze WHERE inspection_date IS NULL").show(truncate=False)

print("=== PROFILE: bad zip / state / coordinates ===")
spark.sql("""SELECT
  SUM(CASE WHEN zip IS NOT NULL AND NOT zip RLIKE '^[0-9]{5}$' THEN 1 ELSE 0 END) bad_zip,
  SUM(CASE WHEN state <> 'IL' THEN 1 ELSE 0 END) non_il_state,
  SUM(CASE WHEN city IS NULL OR UPPER(city) <> 'CHICAGO' THEN 1 ELSE 0 END) non_chicago_city,
  SUM(CASE WHEN latitude IS NOT NULL AND (latitude NOT BETWEEN 41.6 AND 42.1
        OR longitude NOT BETWEEN -88.0 AND -87.4) THEN 1 ELSE 0 END) coords_out_of_range
  FROM bronze""").show()

print("=== PROFILE: violations sample ===")
spark.sql("SELECT SUM(CASE WHEN violations IS NULL THEN 1 ELSE 0 END) null_violations FROM bronze").show()
for r in spark.sql("SELECT violations FROM bronze WHERE violations IS NOT NULL LIMIT 1").collect():
    print(r[0][:700])
