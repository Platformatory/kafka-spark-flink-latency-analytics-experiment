#!/usr/bin/env python3
import threading
import time
from collections import deque, defaultdict
from datetime import datetime
import numpy as np
import dash
from dash import dcc, html
from dash.dependencies import Output, Input
import plotly.graph_objs as go
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import requests

print("Starting Avro consumer, sleeping for 30 seconds for Kafka readiness...")
time.sleep(30)
print("Sleep completed, starting Kafka Avro consumer...")

# Configuration
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
KAFKA_BOOTSTRAP = "kafka1:9092"
SPARK_TOPIC = "processed-topic-1"
FLINK_TOPIC = "processed-topic-2"

# ✅ CRITICAL: Wait for Schema Registry + Verify Schemas EXIST
def wait_for_schemas():
    print("⏳ Waiting for Schema Registry...")
    while True:
        try:
            client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
            
            # Test Schema Registry connectivity
            subjects = client.get_subjects()
            print(f"✅ Schema Registry subjects: {subjects}")
            
            # ✅ Verify REQUIRED schemas exist
            for subject in ["source-topic-value", "processed-topic-1-value", "processed-topic-2-value"]:
                try:
                    schema = client.get_version(subject, "latest")
                    print(f"✅ Schema '{subject}' ready (ID: {schema.schema_id})")
                except Exception as e:
                    print(f"❌ Schema '{subject}' missing: {e}")
                    time.sleep(5)
                    continue
            
            return client
        except Exception as e:
            print(f"Schema Registry not ready: {e}")
            time.sleep(5)

# ✅ Wait for ALL schemas before starting consumers
schema_registry_client = wait_for_schemas()

# ✅ Avro Deserializers (schemas now guaranteed to exist)
spark_avro_deserializer = AvroDeserializer(
    schema_registry_client, 
    "processed-topic-1-value"
)
flink_avro_deserializer = AvroDeserializer(
    schema_registry_client, 
    "processed-topic-2-value"
)

# Kafka consumers
consumer_spark = DeserializingConsumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'latency-consumer-group-spark',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'value.deserializer': spark_avro_deserializer,
    'specific.avro.reader': False
})

consumer_flink = DeserializingConsumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'latency-consumer-group-flink',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'value.deserializer': flink_avro_deserializer,
    'specific.avro.reader': False
})

consumer_spark.subscribe([SPARK_TOPIC])
consumer_flink.subscribe([FLINK_TOPIC])

# Storage (unchanged)
timestamps_per_id_spark = defaultdict(lambda: {'source_timestamp': None, 'kafka_timestamp': None})
timestamps_per_id_flink = defaultdict(lambda: {'source_timestamp': None, 'kafka_timestamp': None})
lock = threading.Lock()
recent_ids_spark = deque(maxlen=100)
recent_ids_flink = deque(maxlen=100)
latencies_spark = []
latencies_flink = []

def parse_iso_timestamp(ts_str):
    try:
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except Exception:
        return None

def consume_loop_spark():
    global latencies_spark
    while True:
        try:
            msg = consumer_spark.poll(1.0)
            if msg is None or msg.error():
                continue
                
            record = msg.value()
            kafka_ts = msg.timestamp()
            
            id_ = record.get('id')
            source_ts_str = record.get('source_timestamp')
            
            if not id_ or not source_ts_str or kafka_ts is None:
                continue

            source_ts_dt = parse_iso_timestamp(source_ts_str)
            if source_ts_dt is None:
                continue
            source_ts_ms = int(source_ts_dt.timestamp() * 1000)
            latency_sec = (kafka_ts - source_ts_ms) / 1000.0

            with lock:
                if id_ not in timestamps_per_id_spark:
                    recent_ids_spark.append(id_)
                timestamps_per_id_spark[id_] = {
                    'source_timestamp': source_ts_ms, 
                    'kafka_timestamp': kafka_ts
                }
                latencies_spark.append(latency_sec)
                if len(latencies_spark) > 100:
                    latencies_spark = latencies_spark[-100:]
                    
        except Exception as e:
            print(f"Spark consumer error: {e}")
            time.sleep(1)

def consume_loop_flink():
    global latencies_flink
    while True:
        try:
            msg = consumer_flink.poll(1.0)
            if msg is None or msg.error():
                continue
                
            record = msg.value()
            kafka_ts = msg.timestamp()
            
            id_ = record.get('id')
            source_ts_str = record.get('source_timestamp')
            
            if not id_ or not source_ts_str or kafka_ts is None:
                continue

            source_ts_dt = parse_iso_timestamp(source_ts_str)
            if source_ts_dt is None:
                continue
            source_ts_ms = int(source_ts_dt.timestamp() * 1000)
            latency_sec = (kafka_ts - source_ts_ms) / 1000.0

            with lock:
                if id_ not in timestamps_per_id_flink:
                    recent_ids_flink.append(id_)
                timestamps_per_id_flink[id_] = {
                    'source_timestamp': source_ts_ms, 
                    'kafka_timestamp': kafka_ts
                }
                latencies_flink.append(latency_sec)
                if len(latencies_flink) > 100:
                    latencies_flink = latencies_flink[-100:]
                    
        except Exception as e:
            print(f"Flink consumer error: {e}")
            time.sleep(1)

# Start threads
threading.Thread(target=consume_loop_spark, daemon=True).start()
threading.Thread(target=consume_loop_flink, daemon=True).start()
print("✅ Consumer threads started!")

# Dash app (unchanged)
def empty_fig(title):
    return go.Figure(
        data=[],
        layout=go.Layout(
            title=title,
            xaxis=dict(title='ID'),
            yaxis=dict(title='Latency (seconds)'),
            font=dict(size=14),
            annotations=[dict(
                text="Waiting for data...",
                xref="paper", yref="paper",
                showarrow=False,
                font=dict(size=20, color="gray"),
                x=0.5, y=0.5,
                align="center"
            )],
            margin=dict(l=40, r=20, t=40, b=40),
            height=400,
            uirevision=True
        )
    )

app = dash.Dash(__name__)
app.layout = html.Div([
    html.H2("Spark & Flink Avro Latency Dashboard"),
    html.Div([
        html.Div([
            dcc.Graph(id='spark-latency-graph'),
            html.H4("Spark Latency (processed-topic-1)"),
            html.Div(id='spark-scorecards', style={'fontSize': 18, 'padding': '10px'})
        ], style={'width': '48%', 'display': 'inline-block'}),
        html.Div([
            dcc.Graph(id='flink-latency-graph'),
            html.H4("Flink Latency (processed-topic-2)"),
            html.Div(id='flink-scorecards', style={'fontSize': 18, 'padding': '10px'})
        ], style={'width': '48%', 'display': 'inline-block'}),
    ]),
    dcc.Interval(id='update-interval', interval=1000, n_intervals=0)
])

def calculate_stats(latencies):
    if not latencies:
        return {'p50': None, 'p95': None, 'p99': None, 'avg': None}
    p50 = np.percentile(latencies, 50)
    p95 = np.percentile(latencies, 95)
    p99 = np.percentile(latencies, 99)
    avg = np.mean(latencies)
    return {'p50': p50, 'p95': p95, 'p99': p99, 'avg': avg}

@app.callback(
    [Output('spark-latency-graph', 'figure'),
     Output('flink-latency-graph', 'figure'),
     Output('spark-scorecards', 'children'),
     Output('flink-scorecards', 'children')],
    [Input('update-interval', 'n_intervals')]
)
def update_graphs(n):
    with lock:
        spark_ids = [id_[:8] + "..." for id_ in recent_ids_spark if id_ in timestamps_per_id_spark]
        spark_latencies = [(timestamps_per_id_spark[id_]['kafka_timestamp'] - timestamps_per_id_spark[id_]['source_timestamp']) / 1000 
                          for id_ in spark_ids]
        flink_ids = [id_[:8] + "..." for id_ in recent_ids_flink if id_ in timestamps_per_id_flink]
        flink_latencies = [(timestamps_per_id_flink[id_]['kafka_timestamp'] - timestamps_per_id_flink[id_]['source_timestamp']) / 1000 
                          for id_ in flink_ids]
        spark_stats = calculate_stats(latencies_spark)
        flink_stats = calculate_stats(latencies_flink)

    spark_fig = empty_fig("Spark Latency") if not spark_ids else go.Figure(
        data=[go.Scatter(x=spark_ids, y=spark_latencies, mode='lines+markers')],
        layout=go.Layout(title='Spark Latency', xaxis={'title': 'ID'}, yaxis={'title': 'Latency (s)'}, height=400)
    )
    
    flink_fig = empty_fig("Flink Latency") if not flink_ids else go.Figure(
        data=[go.Scatter(x=flink_ids, y=flink_latencies, mode='lines+markers')],
        layout=go.Layout(title='Flink Latency', xaxis={'title': 'ID'}, yaxis={'title': 'Latency (s)'}, height=400)
    )

    spark_cards = [
        html.Div(f"p50: {spark_stats['p50']:.3f}s") if spark_stats['p50'] else html.Div("No data"),
        html.Div(f"p95: {spark_stats['p95']:.3f}s") if spark_stats['p95'] else html.Div("No data"),
        html.Div(f"Avg: {spark_stats['avg']:.3f}s") if spark_stats['avg'] else html.Div("No data")
    ]
    
    flink_cards = [
        html.Div(f"p50: {flink_stats['p50']:.3f}s") if flink_stats['p50'] else html.Div("No data"),
        html.Div(f"p95: {flink_stats['p95']:.3f}s") if flink_stats['p95'] else html.Div("No data"),
        html.Div(f"Avg: {flink_stats['avg']:.3f}s") if flink_stats['avg'] else html.Div("No data")
    ]

    return spark_fig, flink_fig, spark_cards, flink_cards

if __name__ == '__main__':
    print("🚀 Starting Dash dashboard on http://0.0.0.0:8050")
    app.run(host='0.0.0.0', port=8050, debug=False)
