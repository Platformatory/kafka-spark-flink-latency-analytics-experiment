import time
import requests
from datetime import datetime, timezone

from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaRecordSerializationSchema, KafkaOffsetsInitializer
from pyflink.datastream.functions import MapFunction
from pyflink.common import Types
from pyflink.datastream.formats.avro import AvroRowDeserializationSchema, AvroRowSerializationSchema

from confluent_kafka.admin import AdminClient

# ------------------- CONFIG -------------------
KAFKA_BROKER        = "kafka1:9092"
SOURCE_TOPIC        = "source-topic"
SINK_TOPIC          = "processed-topic-2"
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
GROUP_ID            = "flink-avro-group"

# ------------------- 1. Wait Kafka -------------------
def check_kafka(broker, topic):
    while True:
        try:
            admin = AdminClient({"bootstrap.servers": broker})
            meta  = admin.list_topics(timeout=5)
            if topic in meta.topics:
                print(f"✅ Broker + topic '{topic}' ready")
                return
        except Exception as e:
            print(f"⏳ Kafka not ready: {e}")
        time.sleep(2)

# ------------------- 2. Fetch schema -------------------
def fetch_schema(subject):
    while True:
        try:
            r = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest", timeout=5)
            if r.status_code == 200:
                print(f"✅ Schema '{subject}' ready")
                return r.json()["schema"]
        except Exception:
            pass
        print(f"⏳ Waiting for schema '{subject}' ...")
        time.sleep(5)

check_kafka(KAFKA_BROKER, SOURCE_TOPIC)

source_schema_str = fetch_schema(f"{SOURCE_TOPIC}-value")
sink_schema_str   = fetch_schema(f"{SINK_TOPIC}-value")

# ------------------- 3. Flink env -------------------
env = StreamExecutionEnvironment.get_execution_environment()
env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
env.set_parallelism(1)

# ------------------- 4. Avro schemas (Java-backed) -------------------
source_deser = AvroRowDeserializationSchema.builder() \
    .set_schema_string(source_schema_str) \
    .build()

sink_ser = AvroRowSerializationSchema.builder() \
    .set_schema_string(sink_schema_str) \
    .build()

# ------------------- 5. Kafka Source -------------------
kafka_source = KafkaSource.builder()\
    .set_bootstrap_servers(KAFKA_BROKER)\
    .set_topics(SOURCE_TOPIC)\
    .set_group_id(GROUP_ID)\
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())\
    .set_value_only_deserializer(source_deser)\
    .build()

ds = env.from_source(
    kafka_source,
    watermark_strategy=None,
    source_name="Kafka Avro Source"
)

# ------------------- 6. MapFunction -------------------
class TransformMap(MapFunction):
    def map(self, record):
        return {
            "id": str(record.get("id")),
            "full_name": f"{record.get('first_name')} {record.get('last_name')}",
            "total_value": int(record.get("value1")) + int(record.get("value2")),
            "processed_timestamp": datetime.now(timezone.utc).isoformat(),
            "source_timestamp": record.get("timestamp")
        }

ds = ds.map(TransformMap(), output_type=Types.MAP(Types.STRING(), Types.STRING()))

# ------------------- 7. Kafka Sink -------------------
record_serializer = KafkaRecordSerializationSchema.builder()\
    .set_topic(SINK_TOPIC)\
    .set_value_serialization_schema(sink_ser)\
    .build()

kafka_sink = KafkaSink.builder()\
    .set_bootstrap_servers(KAFKA_BROKER)\
    .set_record_serializer(record_serializer)\
    .build()

ds.sink_to(kafka_sink)

# ------------------- 8. Execute -------------------
env.execute("Flink Java-backed Avro Job")