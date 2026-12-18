from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder.appName("check")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder).getOrCreate()
print("Spark:", spark.version)
spark.range(5).write.format("delta").mode("overwrite").save("/tmp/delta_test")
print("Delta rows:", spark.read.format("delta").load("/tmp/delta_test").count())
