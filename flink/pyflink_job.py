import time
from datetime import datetime, timezone
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaRecordSerializationSchema
from pyflink.datastream.formats.json import JsonRowDeserializationSchema, JsonRowSerializationSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.common import WatermarkStrategy
from pyflink.common import Row
from kafka import KafkaConsumer, KafkaAdminClient
from kafka.errors import NoBrokersAvailable

# Retry mechanism to check Kafka broker availability
def check_kafka_availability(broker, topic):
    while True:
        try:
            print(f"Checking Kafka broker at {broker} for topic {topic}...")
            # Create a Kafka AdminClient to describe topics and check availability
            admin_client = KafkaAdminClient(bootstrap_servers=broker)
            # Describe topics to see if the topic exists
            topics = admin_client.list_topics()
            if topic in topics:
                print(f"Kafka broker at {broker} is available and topic {topic} exists.")
                break  # Topic exists, exit loop
            else:
                print(f"Topic {topic} does not exist on broker {broker}. Retrying in 1 second...")
                time.sleep(1)
            admin_client.close()
        except NoBrokersAvailable:
            print("Kafka broker not available. Retrying in 1 second...")
            time.sleep(1)  # Wait before retrying
        except Exception as e:
            print(f"Error while checking Kafka: {e}. Retrying in 1 second...")
            time.sleep(1)

# Sleep for 10 seconds to give Kafka time to initialize (optional in this case)
# time.sleep(10)

# Check Kafka availability before setting up Flink job
KAFKA_BROKER = "kafka1:9092"
KAFKA_TOPIC = "source-topic"
check_kafka_availability(KAFKA_BROKER, KAFKA_TOPIC)

# Set up the Flink stream execution environment
env = StreamExecutionEnvironment.get_execution_environment()
env.add_jars("file:///app/libs/flink-connector-kafka-4.0.1-2.0.jar")
env.add_jars("file:///app/libs/kafka-clients-4.1.0.jar")
env.set_runtime_mode(RuntimeExecutionMode.STREAMING)  # Set to streaming mode
env.set_parallelism(1)  # Set parallelism to 1 for simplicity

# Define Row Type Information (modify these fields as per your actual data structure)
row_type_info = Types.ROW_NAMED(
    ['id', 'first_name', 'last_name', 'value1', 'value2', 'timestamp'], 
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.INT(), Types.STRING()]
)

# Define the JSON Deserialization Schema for reading data from Kafka
json_format = JsonRowDeserializationSchema.builder().type_info(row_type_info).build()

# Kafka Source (reading from 'source-topic')
source = KafkaSource.builder() \
    .set_bootstrap_servers(KAFKA_BROKER) \
    .set_topics(KAFKA_TOPIC) \
    .set_group_id("my-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .set_value_only_deserializer(json_format) \
    .build()

# Create a data stream from the Kafka source
ds = env.from_source(
    source, 
    WatermarkStrategy.no_watermarks(),  # No watermarks for simplicity
    "Kafka Source"
)

# Process the data (convert the row into the required format)
def process_row(row):
    id_value = row[0]
    first_name = row[1]
    last_name = row[2]
    value1 = row[3]
    value2 = row[4]
    timestamp = row[5]  # Extract 'timestamp' from the source record
    
    # Create the new fields
    full_name = f"{first_name} {last_name}"
    total_value = value1 + value2
    processed_timestamp = datetime.now(timezone.utc).isoformat()  # Current UTC time
    source_timestamp = timestamp  # Use the 'timestamp' from the source Kafka record

    # Return a Row including the new 'source_timestamp'
    return Row(id_value, full_name, total_value, processed_timestamp, source_timestamp)

# Apply the 'process_row' transformation and update the output type
ds = ds.map(
    process_row, 
    output_type=Types.ROW([Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(), Types.STRING()])
)

# Define Row Type Information for Kafka Sink
sink_row_type_info = Types.ROW_NAMED(
    ['id', 'full_name', 'total_value', 'processed_timestamp', 'source_timestamp'], 
    [Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(), Types.STRING()]
)

# Define the JSON Serialization Schema for writing to Kafka
json_sink_format = JsonRowSerializationSchema.builder().with_type_info(sink_row_type_info).build()

# Kafka Sink (writing to 'processed-topic-2')
MY_SINK_TOPIC = "processed-topic-2"
MY_BOOTSTRAP_SERVERS = KAFKA_BROKER

# Set up the Kafka Sink with the JSON serialization schema
record_serializer = KafkaRecordSerializationSchema.builder() \
    .set_topic(MY_SINK_TOPIC) \
    .set_value_serialization_schema(json_sink_format) \
    .build()

# Set up the Kafka Sink with the record serializer
sink = KafkaSink.builder() \
    .set_bootstrap_servers(MY_BOOTSTRAP_SERVERS) \
    .set_record_serializer(record_serializer) \
    .build()

# Write the processed data to Kafka
ds.sink_to(sink)

# Execute the job
env.execute("Flink Kafka DataStream Job")
