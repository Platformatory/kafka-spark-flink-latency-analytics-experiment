#!/usr/bin/env python3
import requests
import json
import time
import sys

SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
KAFKA_BOOTSTRAP = "kafka1:9092"

time.sleep(30)

def register_schema(subject, schema):
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions"
    # try:
    #     print(f"Attempting to connect to {SCHEMA_REGISTRY_URL}")
    #     response = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/")
    #     print(response.status_code, response.text)
    # except Exception as e:
    #     print(f"Error connecting: {e}")    
    # try:
    #     check = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest")
    #     print(f"Schema {subject} already exists")
    #     return
    # except:
    #     pass
    
    print(f"📝 Registering schema: {subject}")
    response = requests.post(url, json={"schema": json.dumps(schema)})
    
    if response.status_code in [200, 201]:
        print(f"Registered {subject}")
    else:
        print(f"Failed {subject}: {response.text}")
        sys.exit(1)

if __name__ == "__main__":
    
    producer_schema = {
        "type": "record",
        "name": "CustomerRecord",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "first_name", "type": "string"},
            {"name": "last_name", "type": "string"},
            {"name": "value1", "type": "int"},
            {"name": "value2", "type": "int"},
            {"name": "timestamp", "type": "string"}
        ]
    }
    
    spark_schema = {
        "type": "record",
        "name": "ProcessedCustomerRecord",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "full_name", "type": "string"},
            {"name": "total_value", "type": "int"},
            {"name": "processed_timestamp", "type": "string"},
            {"name": "source_timestamp", "type": "string"}
        ]
    }
    
    flink_schema = {
        "type": "record",
        "name": "FlinkProcessedRecord",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "full_name", "type": "string"},
            {"name": "total_value", "type": "int"},
            {"name": "processed_timestamp", "type": "string"},
            {"name": "source_timestamp", "type": "string"}
        ]
    }
    
    # Register ALL schemas
    register_schema("source-topic-value", producer_schema)
    register_schema("processed-topic-1-value", spark_schema)
    register_schema("processed-topic-2-value", flink_schema)
    
    print("ALL schemas registered! Apps can start clean.")
