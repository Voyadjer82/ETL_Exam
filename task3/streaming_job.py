from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("KafkaLoanStreaming")
    .getOrCreate()
)

schema = StructType([
    StructField("application_id", StringType()),
    StructField("customer", StructType([
        StructField("customer_id", StringType()),
        StructField("region", StringType())
    ])),
    StructField("loan", StructType([
        StructField("amount", IntegerType()),
        StructField("term_months", IntegerType())
    ])),
    StructField("scoring", StructType([
        StructField("score", IntegerType()),
        StructField("risk_level", StringType())
    ])),
    StructField("decision_status", StringType()),
    StructField("submitted_at", StringType())
])

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "rc1e-nm8j0q9kusfpq57c.mdb.yandexcloud.net:9091")
    .option("subscribe", "loan_applications")
    .option("startingOffsets", "earliest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
    .option(
        "kafka.sasl.jaas.config",
        'org.apache.kafka.common.security.scram.ScramLoginModule required username="spark-user" password="a1408030A";'
    )
    .load()
)

json_df = (
    df.selectExpr("CAST(value AS STRING)")
      .select(
          from_json(col("value"), schema).alias("data")
      )
)

flat_df = json_df.select(
    col("data.application_id").alias("application_id"),
    col("data.customer.customer_id").alias("customer_id"),
    col("data.customer.region").alias("region"),
    col("data.loan.amount").alias("amount"),
    col("data.loan.term_months").alias("term_months"),
    col("data.scoring.score").alias("score"),
    col("data.scoring.risk_level").alias("risk_level"),
    col("data.decision_status").alias("decision_status"),
    col("data.submitted_at").alias("submitted_at")
)

query = (
    flat_df.writeStream
    .format("parquet")
    .option(
        "path",
        "s3a://kafka-bucket/kafka_output/"
    )
    .option(
        "checkpointLocation",
        "s3a://kafka-bucket/checkpoints/"
    )
    .outputMode("append")
    .start()
)

query.awaitTermination(120)
query.stop()