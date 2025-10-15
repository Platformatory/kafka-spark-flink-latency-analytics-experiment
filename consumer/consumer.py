import json
import threading
import time
from collections import deque, defaultdict
from datetime import datetime
from kafka import KafkaConsumer
import dash
from dash import dcc, html
from dash.dependencies import Output, Input
import plotly.graph_objs as go
import numpy as np

print("Starting consumer, sleeping for 30 seconds for Kafka readiness...")
time.sleep(30)
print("Sleep completed, starting Kafka consumer...")

# Kafka configuration
bootstrap_servers = ['kafka1:9092']
sink_topics_spark = ['processed-topic-1']  # Spark topic
sink_topics_flink = ['processed-topic-2']  # Flink topic

# Kafka consumers
consumer_spark = KafkaConsumer(
    *sink_topics_spark,
    bootstrap_servers=bootstrap_servers,
    auto_offset_reset='earliest',
    group_id='latency-consumer-group-spark',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=1000,
)

consumer_flink = KafkaConsumer(
    *sink_topics_flink,
    bootstrap_servers=bootstrap_servers,
    auto_offset_reset='earliest',
    group_id='latency-consumer-group-flink',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=1000,
)

# Latency storage and locks
timestamps_per_id_spark = defaultdict(lambda: {'source_timestamp': None, 'kafka_timestamp': None})
timestamps_per_id_flink = defaultdict(lambda: {'source_timestamp': None, 'kafka_timestamp': None})
lock = threading.Lock()

# Recent ID queues with maxlen=100 for flushing and latency percentile computation
recent_ids_spark = deque(maxlen=100)
recent_ids_flink = deque(maxlen=100)

# Additional storage for latencies for percentile calculation and flushing every 100 records
latencies_spark = []
latencies_flink = []

# Timestamp parser
def parse_iso_timestamp(ts_str):
    try:
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except Exception:
        return None

# Consume loop for Spark
def consume_loop_spark():
    global latencies_spark
    while True:
        try:
            for msg in consumer_spark:
                record = msg.value
                id_ = record.get('id')
                source_ts_str = record.get('source_timestamp')
                kafka_ts = msg.timestamp  # in ms since epoch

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
                    timestamps_per_id_spark[id_] = {'source_timestamp': source_ts_ms, 'kafka_timestamp': kafka_ts}
                    latencies_spark.append(latency_sec)
                    # Flush if exceeding 100 records
                    if len(latencies_spark) > 100:
                        latencies_spark = latencies_spark[-100:]
        except Exception as e:
            print(f"Kafka consumer (Spark) error: {e}")
            time.sleep(1)

# Consume loop for Flink
def consume_loop_flink():
    global latencies_flink
    while True:
        try:
            for msg in consumer_flink:
                record = msg.value
                id_ = record.get('id')
                source_ts_str = record.get('source_timestamp')
                kafka_ts = msg.timestamp  # in ms since epoch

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
                    timestamps_per_id_flink[id_] = {'source_timestamp': source_ts_ms, 'kafka_timestamp': kafka_ts}
                    latencies_flink.append(latency_sec)
                    # Flush if exceeding 100 records
                    if len(latencies_flink) > 100:
                        latencies_flink = latencies_flink[-100:]
        except Exception as e:
            print(f"Kafka consumer (Flink) error: {e}")
            time.sleep(1)

# Start consumer threads
threading.Thread(target=consume_loop_spark, daemon=True).start()
threading.Thread(target=consume_loop_flink, daemon=True).start()

# Empty figure template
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

# Initialize Dash app
app = dash.Dash(__name__)

app.layout = html.Div([
    html.H2("Spark and Flink Latency from Sink Topics"),
    html.Div([
        html.Div([
            dcc.Graph(id='spark-latency-graph'),
            html.H4("Spark Latency Statistics"),
            html.Div(id='spark-scorecards', style={'fontSize': 18, 'padding': '10px'})
        ], style={'width': '48%', 'display': 'inline-block'}),
        html.Div([
            dcc.Graph(id='flink-latency-graph'),
            html.H4("Flink Latency Statistics"),
            html.Div(id='flink-scorecards', style={'fontSize': 18, 'padding': '10px'})
        ], style={'width': '48%', 'display': 'inline-block'}),
    ]),
    dcc.Interval(id='update-interval', interval=1000, n_intervals=0)
])

# Calculate percentiles and average
def calculate_stats(latencies):
    if not latencies:
        return {'p50': None, 'p95': None, 'p99': None, 'avg': None}
    p50 = np.percentile(latencies, 50)
    p95 = np.percentile(latencies, 95)
    p99 = np.percentile(latencies, 99)
    avg = np.mean(latencies)
    return {'p50': p50, 'p95': p95, 'p99': p99, 'avg': avg}

# Update callback
@app.callback(
    [Output('spark-latency-graph', 'figure'),
     Output('flink-latency-graph', 'figure'),
     Output('spark-scorecards', 'children'),
     Output('flink-scorecards', 'children')],
    [Input('update-interval', 'n_intervals')]
)
def update_graphs(n):
    with lock:
        # Prepare Spark latency data for graph
        spark_ids = []
        spark_latencies = []
        for id_ in recent_ids_spark:
            data = timestamps_per_id_spark[id_]
            kafka_ts = data.get('kafka_timestamp')
            source_ts = data.get('source_timestamp')
            if kafka_ts and source_ts:
                spark_ids.append(id_[:8] + "...")
                spark_latencies.append((kafka_ts - source_ts) / 1000)

        # Prepare Flink latency data for graph
        flink_ids = []
        flink_latencies = []
        for id_ in recent_ids_flink:
            data = timestamps_per_id_flink[id_]
            kafka_ts = data.get('kafka_timestamp')
            source_ts = data.get('source_timestamp')
            if kafka_ts and source_ts:
                flink_ids.append(id_[:8] + "...")
                flink_latencies.append((kafka_ts - source_ts) / 1000)

        # Calculate stats on recent flushed latencies (last 100)
        spark_stats = calculate_stats(latencies_spark)
        flink_stats = calculate_stats(latencies_flink)

    # Create Spark latency figure
    spark_fig = empty_fig("Spark Latency (processed-topic-1)")
    if spark_ids:
        spark_fig = go.Figure(
            data=[go.Scatter(x=spark_ids, y=spark_latencies, mode='lines+markers', name='Spark Latency')],
            layout=go.Layout(
                title='Spark Latency (processed-topic-1)',
                xaxis={'title': 'ID'},
                yaxis={'title': 'Latency (seconds)'},
                height=400,
                uirevision=True
            )
        )

    # Create Flink latency figure
    flink_fig = empty_fig("Flink Latency (processed-topic-2)")
    if flink_ids:
        flink_fig = go.Figure(
            data=[go.Scatter(x=flink_ids, y=flink_latencies, mode='lines+markers', name='Flink Latency')],
            layout=go.Layout(
                title='Flink Latency (processed-topic-2)',
                xaxis={'title': 'ID'},
                yaxis={'title': 'Latency (seconds)'},
                height=400,
                uirevision=True
            )
        )

    # Create scorecards for Spark
    spark_cards = []
    if spark_stats['p50'] is not None:
        spark_cards = [
            html.Div(f"p50 (Median): {spark_stats['p50']:.3f} s"),
            html.Div(f"p95: {spark_stats['p95']:.3f} s"),
            html.Div(f"p99: {spark_stats['p99']:.3f} s"),
            html.Div(f"Average: {spark_stats['avg']:.3f} s"),
        ]
    else:
        spark_cards = [html.Div("No latency data yet.")]

    # Create scorecards for Flink
    flink_cards = []
    if flink_stats['p50'] is not None:
        flink_cards = [
            html.Div(f"p50 (Median): {flink_stats['p50']:.3f} s"),
            html.Div(f"p95: {flink_stats['p95']:.3f} s"),
            html.Div(f"p99: {flink_stats['p99']:.3f} s"),
            html.Div(f"Average: {flink_stats['avg']:.3f} s"),
        ]
    else:
        flink_cards = [html.Div("No latency data yet.")]

    return spark_fig, flink_fig, spark_cards, flink_cards

# Run app
if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8050, debug=False)
