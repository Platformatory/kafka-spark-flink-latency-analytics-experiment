#!/usr/bin/env python3
import time
import uuid
import random
from datetime import datetime
import requests
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
KAFKA_BROKER = "kafka1:9092"
SOURCE_TOPIC = "source-topic"

# Wait for Schema Registry and fetch actual schema string
def get_schema(subject_name):
    while True:
        try:
            resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject_name}/versions/latest")
            if resp.status_code == 200:
                print(f"✅ Schema '{subject_name}' ready")
                return resp.json()["schema"]
        except:
            pass
        print("⏳ Waiting for Schema Registry...")
        time.sleep(5)

schema_str = get_schema("source-topic-value")

# Schema Registry client
schema_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

# Pass the actual schema string to AvroSerializer
avro_serializer = AvroSerializer(schema_client, schema_str)

# Kafka producer config
producer_conf = {'bootstrap.servers': KAFKA_BROKER, 'linger.ms': 1}
producer = Producer(producer_conf)

def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")

def produce_record():
    first_names = ["John", "Jane", "Alice", "Bob"]
    last_names = ["Smith", "Johnson", "Williams", "Brown"]

    record = {
        'id': str(uuid.uuid4()),
        'first_name': random.choice(first_names),
        'last_name': random.choice(last_names),
        'value1': random.randint(1, 100),
        'value2': random.randint(1, 100),
        'timestamp': datetime.utcnow().isoformat()
    }

    serialized = avro_serializer(record, SerializationContext(SOURCE_TOPIC, MessageField.VALUE))
    producer.produce(topic=SOURCE_TOPIC, value=serialized, callback=delivery_report)
    producer.poll(0)

if __name__ == "__main__":
    print("🚀 Starting Avro Producer...")
    while True:
        produce_record()
        time.sleep(0.01)