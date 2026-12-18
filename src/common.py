from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

CSV_PATH = "data/food_inspections.csv"
PARQUET_BASE = "data/parquet"

def get_spark(app="lakehouse"):
    builder = (SparkSession.builder.appName(app)
        .master("local[4]")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

from pyspark.sql.types import *
SCHEMA = StructType([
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

import os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_PATH = os.path.join(ROOT, "data", "food_inspections.csv")
PARQUET_BASE = os.path.join(ROOT, "data", "parquet")
