from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, max

spark = SparkSession.builder.appName("ved-stats").getOrCreate()

spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")

df = spark.read.parquet("s3a://ved-refined/input/")

result = (
    df.groupBy("VehId")
      .agg(
          avg("Vehicle_Speed_km_per_h").alias("avg_speed"),
          max("Vehicle_Speed_km_per_h").alias("max_speed"),
          avg("Engine_RPM_RPM").alias("avg_rpm")
      )
)

result.write.mode("overwrite").parquet("s3a://ved-refined/output/")

spark.stop()