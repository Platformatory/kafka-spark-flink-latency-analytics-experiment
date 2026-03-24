from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import (
    concat_ws,
    col,
    current_timestamp,
    date_format,   # 👈 ADD THIS
    to_json,
    struct
)
import requests
import time

SCHEMA_REGISTRY = "http://schema-registry:8081"

def wait_for_schema():
    for _ in range(20):
        try:
            r = requests.get(f"{SCHEMA_REGISTRY}/subjects/source-topic-value/versions/latest")
            if r.status_code == 200:
                return r.json()["schema"]
        except:
            pass
        time.sleep(3)
    raise Exception("Schema not ready")

schema_str = wait_for_schema()

spark = SparkSession.builder \
    .appName("KafkaAvroSparkProcessor") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-consumer") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.jars",
        "/app/jars/spark-sql-kafka-0-10_2.12-3.3.0.jar,"
        "/app/jars/kafka-clients-3.7.0.jar,"
        "/app/jars/spark-streaming-kafka-0-10-assembly_2.12-3.3.0.jar,"
        "/app/jars/commons-pool2-2.12.0.jar,"
        "/app/jars/spark-token-provider-kafka-0-10_2.12-3.3.0.jar,"
        "/app/jars/spark-avro_2.12-3.3.0.jar"
    ) \
    .getOrCreate()

input_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:9092") \
    .option("subscribe", "source-topic") \
    .option("startingOffsets", "earliest") \
    .load()

# Deserialize
avro_df = input_df.select(
    from_avro(col("value"), schema_str).alias("data")
).select("data.*")

# Transform (FIXED)
transformed = avro_df \
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name"))) \
    .withColumn("total_value", col("value1") + col("value2")) \
    .withColumn("processed_timestamp", date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss")) \
    .withColumnRenamed("timestamp", "source_timestamp") \
    .select(
        "id",
        "full_name",
        "total_value",
        "processed_timestamp",   # now STRING
        "source_timestamp"
    )

# Kafka output
query = transformed \
    .selectExpr(
        "CAST(id AS STRING) AS key",
        "to_json(struct(*)) AS value"   # still JSON (safe)
    ) \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:9092") \
    .option("topic", "processed-topic-1") \
    .option("checkpointLocation", "/tmp/spark/checkpoint") \
    .start()

query.awaitTermination()