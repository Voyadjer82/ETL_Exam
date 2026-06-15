import json
import random
from datetime import datetime

from pyspark.sql import SparkSession

BOOTSTRAP_SERVERS = "rc1e-nm8j0q9kusfpq57c.mdb.yandexcloud.net:9091"
TOPIC = "loan_applications"
USERNAME = "spark-user"
PASSWORD = "a1408030A"

spark = SparkSession.builder.appName("KafkaLoanProducer").getOrCreate()

rows = []

for i in range(60000):
    msg = {
        "application_id": f"loan_{i}",
        "customer": {
            "customer_id": f"cust_{random.randint(1, 100000)}",
            "region": random.choice(["DE-HE", "DE-BE", "DE-HH", "DE-BW"])
        },
        "loan": {
            "amount": random.randint(1000, 50000),
            "term_months": random.choice([12, 24, 36, 48, 60])
        },
        "scoring": {
            "score": random.randint(300, 900),
            "risk_level": random.choice(["low", "medium", "high"])
        },
        "documents": [
            {
                "type": "passport",
                "status": "verified"
            }
        ],
        "decision_status": random.choice(["approved", "manual_review", "rejected"]),
        "submitted_at": datetime.utcnow().isoformat()
    }

    rows.append((json.dumps(msg),))

df = spark.createDataFrame(rows, ["value"])

(
    df.write
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("topic", TOPIC)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
    .option(
        "kafka.sasl.jaas.config",
        f'org.apache.kafka.common.security.scram.ScramLoginModule required username="{USERNAME}" password="{PASSWORD}";'
    )
    .save()
)

spark.stop()