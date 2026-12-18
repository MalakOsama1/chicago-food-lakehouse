import time, subprocess
from pyspark.sql import functions as F
from pyspark.sql.types import *
from common import get_spark, CSV_PATH, PARQUET_BASE

spark = get_spark("csv_to_parquet")

schema = StructType([
    StructField("inspection_id", IntegerType()),
    StructField("dba_name", StringType()),
    StructField("aka_name", StringType()),
    StructField("license_no", StringType()),
    StructField("facility_type", StringType()),
    StructField("risk", StringType()),
    StructField("address", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("zip", StringType()),
    StructField("inspection_date", DateType()),
    StructField("inspection_type", StringType()),
    StructField("results", StringType()),
    StructField("violations", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("location", StringType()),
])

df = spark.read.csv(CSV_PATH, header=True, schema=schema, multiLine=True,
                    escape='"', dateFormat="MM/dd/yyyy", mode="PERMISSIVE")

print("=== SCHEMA ===")
df.printSchema()

t = time.time()
n = df.count()
print(f"Row count: {n}  (CSV scan took {time.time()-t:.2f}s)")
df.agg(F.min("inspection_date").alias("min_date"),
       F.max("inspection_date").alias("max_date"),
       F.sum(F.col("inspection_date").isNull().cast("int")).alias("null_dates"),
       F.countDistinct("inspection_id").alias("distinct_ids")).show()

df = df.withColumn("inspection_year", F.year("inspection_date"))

t = time.time()
(df.write.mode("overwrite").partitionBy("inspection_year")
   .option("compression", "snappy").parquet(f"{PARQUET_BASE}/snappy"))
print(f"Parquet (snappy, partitioned by inspection_year) written in {time.time()-t:.2f}s")

print("=== SIZES ===")
print(subprocess.run(["du", "-sh", CSV_PATH, f"{PARQUET_BASE}/snappy"],
                     capture_output=True, text=True).stdout)
print(subprocess.run("ls data/parquet/snappy | head -n 8", shell=True,
                     capture_output=True, text=True).stdout)
