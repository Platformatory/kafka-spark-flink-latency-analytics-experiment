import time
import json
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable  # Import the specific error
import random
import uuid
from datetime import datetime

KAFKA_BROKER = 'kafka1:9092'
KAFKA_TOPIC = 'source-topic'

first_names = ["John", "Jane", "Alice", "Bob", "Charlie", "David", "Emma", "Grace", "Hannah", "Ivy"]
last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Martinez", "Hernandez", "Lopez", "Miller"]

# Simple data generator
def generate_data():
    first_name = random.choice(first_names)
    last_name = random.choice(last_names)
    return {
        'id': str(uuid.uuid4()),
        'first_name': first_name,
        'last_name': last_name,
        'value1': random.randint(1, 100),
        'value2': random.randint(1, 100),
        'timestamp': datetime.utcnow().isoformat()  # Use UTC timestamp
    }

# Function to create a Kafka producer and check Kafka broker availability
def create_kafka_producer():
    producer = None
    while producer is None:
        try:
            print("Checking Kafka broker availability...")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            # Try a simple connection (optional, but ensures it's working)
            producer.partitions_for(KAFKA_TOPIC)
            print("Kafka broker is available. Producer created successfully.")
        except NoBrokersAvailable as e:
            print(f"Kafka connection failed: {e}. No brokers available. Retrying in 1 second...")
            time.sleep(1)  # Wait before retrying
        except Exception as e:
            print(f"Kafka connection failed: {e}. Retrying in 1 second...")
            time.sleep(1)  # Wait before retrying
    return producer

# Produce data at high rate
def produce_data(producer):
    for i in range(10000000):  # Generate 10M records
        data = generate_data()
        producer.send(KAFKA_TOPIC, key=str(i).encode('utf-8'), value=data)
        time.sleep(0.0001)  # Simulate high rate of data

if __name__ == "__main__":
    producer = create_kafka_producer()  # Initial Kafka connection check
    produce_data(producer)  # Start producing data once Kafka is ready
