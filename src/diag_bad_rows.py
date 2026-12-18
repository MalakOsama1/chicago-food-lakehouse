from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from common import get_spark, CSV_PATH, SCHEMA

spark = get_spark("diag")
schema_c = StructType(SCHEMA.fields + [StructField("_corrupt_record", StringType())])
df = (spark.read.csv(CSV_PATH, header=True, schema=schema_c, multiLine=True,
                     escape='"', dateFormat="MM/dd/yyyy", mode="PERMISSIVE")).cache()
bad = df.filter(F.col("_corrupt_record").isNotNull())
print("=== DIAG: UNPARSED RECORDS ===")
print("Unparsed record count:", bad.count())
for r in bad.select("_corrupt_record").collect():
    print(repr(r[0][:400]))
