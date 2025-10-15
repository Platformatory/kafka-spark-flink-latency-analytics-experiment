from pyspark.sql import SparkSession
from pyspark.sql.functions import concat_ws, col, current_timestamp
from pyspark.sql import functions as F
from pyspark.sql.types import *
import time

# Create Spark Session
spark = SparkSession.builder \
    .appName("KafkaSparkProcessor") \
    .master("spark://spark-master:7077") \
    .config("spark.driver.host", "spark-consumer") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.metrics.conf.*.sink.console.enabled", "false") \
    .config("spark.metrics.conf.*.sink.graphite.enabled", "false") \
    .config("spark.jars", "/app/jars/spark-sql-kafka-0-10_2.12-3.3.0.jar,/app/jars/kafka-clients-3.7.0.jar,/app/jars/spark-streaming-kafka-0-10-assembly_2.12-3.3.0.jar,/app/jars/commons-pool2-2.12.0.jar,/app/jars/spark-token-provider-kafka-0-10_2.12-3.3.0.jar") \
    .getOrCreate()

print("Preparing schema")
# Define schema matching your Kafka messages
schema = StructType([
    StructField("id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("value1", IntegerType(), True),
    StructField("value2", IntegerType(), True),
    StructField("timestamp", StringType(), True),
])

print("Reading stream")
# Read Kafka stream
input_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:9092") \
    .option("subscribe", "source-topic") \
    .option("startingOffsets", "earliest") \
    .load()

# Deserialize JSON and parse as columns
json_df = input_df.selectExpr("CAST(value AS STRING)", "timestamp as source_timestamp") \
    .select(F.from_json("value", schema).alias("data"), "source_timestamp") \
    .select("data.*", "source_timestamp")

# Transformations: combine first and last name, sum values, add processed timestamp
transformed_df = json_df \
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name"))) \
    .withColumn("total_value", col("value1") + col("value2")) \
    .withColumn("processed_timestamp", current_timestamp()) \
    .select("id", "full_name", "total_value", "processed_timestamp", "source_timestamp")

print("Sinking data")
# Write back to Kafka topic
query = transformed_df \
    .selectExpr("CAST(id AS STRING) AS key", "to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:9092") \
    .option("topic", "processed-topic-1") \
    .option("checkpointLocation", "/tmp/spark/checkpoint") \
    .start()

query.awaitTermination()
