from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, count, sum as _sum, when, stddev_samp,
    percentile_approx, max as _max, lit, coalesce, pow as _pow
)
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from pathlib import Path
from datetime import timezone
from zoneinfo import ZoneInfo

spark = (SparkSession.builder
    .appName("NetworkMonitor")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate())

raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "network-metrics") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

value_df = raw.selectExpr("CAST(value AS STRING)", "CAST(timestamp AS TIMESTAMP) as kafka_timestamp")
schema = ",".join([
    "destination_port INT",
    "flow_duration DOUBLE",
    "flow_bytes_per_sec DOUBLE",
    "flow_packets_per_sec DOUBLE",
    "fwd_packets_per_sec DOUBLE",
    "bwd_packets_per_sec DOUBLE",
    "total_fwd_packets INT",
    "total_bwd_packets INT",
    "total_length_fwd DOUBLE",
    "total_length_bwd DOUBLE",
    "packet_length_mean DOUBLE",
    "packet_length_std DOUBLE",
    "packet_length_min DOUBLE",
    "packet_length_max DOUBLE",
    "fwd_iat_mean DOUBLE",
    "fwd_iat_std DOUBLE",
    "flow_iat_mean DOUBLE",
    "flow_iat_std DOUBLE",
    "flow_iat_max DOUBLE",
    "psh_flag_count INT",
    "syn_flag_count INT",
    "rst_flag_count INT",
    "ack_flag_count INT",
    "ece_flag_count INT",
    "cwe_flag_count INT",
    "active_mean DOUBLE",
    "idle_mean DOUBLE",
    "init_win_bytes_fwd INT",
    "init_win_bytes_bwd INT",
    "subflow_fwd_packets INT",
    "subflow_fwd_bytes INT",
    "subflow_bwd_packets INT",
    "subflow_bwd_bytes INT",
    "label STRING",
])
df = value_df.select(from_json("value", schema).alias("data"), "kafka_timestamp").select("data.*", "kafka_timestamp")

# Derived helpers
df = df.withColumn("dur_s", (coalesce(col("flow_duration"), lit(0.0)) / lit(1e6)))

# Global aggregates per minute
eps = lit(1e-6)
global_agg = df.groupBy(window(col("kafka_timestamp"), "1 minute")).agg(
    avg("flow_bytes_per_sec").alias("avg_bandwidth_bps"),
    ( _sum(coalesce(col("total_length_fwd"), lit(0.0))) * lit(8.0) / (_sum(col("dur_s")) + eps) ).alias("fwd_bps"),
    ( _sum(coalesce(col("total_length_bwd"), lit(0.0))) * lit(8.0) / (_sum(col("dur_s")) + eps) ).alias("bwd_bps"),
    avg("fwd_packets_per_sec").alias("fwd_pps"),
    avg("bwd_packets_per_sec").alias("bwd_pps"),
    percentile_approx(col("flow_iat_mean"), lit(0.95)).alias("latency_p95_ms"),
    _max("flow_iat_max").alias("latency_max_ms"),
    stddev_samp("fwd_iat_mean").alias("jitter_ms"),
    ( _sum(coalesce(col("rst_flag_count"), lit(0))) / (_sum(coalesce(col("total_fwd_packets"), lit(0))) + _sum(coalesce(col("total_bwd_packets"), lit(0))) + eps) ).alias("rst_rate"),
    ( _sum(coalesce(col("syn_flag_count"), lit(0))) / (_sum(coalesce(col("total_fwd_packets"), lit(0))) + _sum(coalesce(col("total_bwd_packets"), lit(0))) + eps) ).alias("syn_rate"),
    avg("packet_length_mean").alias("packet_size_mean"),
    stddev_samp("packet_length_mean").alias("packet_size_std"),
    _pow(stddev_samp("packet_length_mean"), lit(2)).alias("packet_size_var"),
    avg("active_mean").alias("active_mean"),
    avg("idle_mean").alias("idle_mean"),
    avg("init_win_bytes_fwd").alias("init_win_bytes_fwd"),
    avg("init_win_bytes_bwd").alias("init_win_bytes_bwd"),
    _sum(coalesce(col("subflow_fwd_packets"), lit(0))).alias("subflow_fwd_packets"),
    _sum(coalesce(col("subflow_bwd_packets"), lit(0))).alias("subflow_bwd_packets"),
    count("*").alias("event_count"),
    _sum(when(col("label") != "BENIGN", lit(1)).otherwise(lit(0))).alias("anomaly_count")
)
global_agg = global_agg.withColumn("down_up_ratio", (col("bwd_bps") / (col("fwd_bps") + eps)))

# Per-destination port aggregates per minute
port_agg = df.groupBy(window(col("kafka_timestamp"), "1 minute"), col("destination_port")).agg(
    ( _sum(coalesce(col("total_length_fwd"), lit(0.0))) * lit(8.0) / (_sum(col("dur_s")) + eps) ).alias("fwd_bps"),
    ( _sum(coalesce(col("total_length_bwd"), lit(0.0))) * lit(8.0) / (_sum(col("dur_s")) + eps) ).alias("bwd_bps"),
    percentile_approx(col("flow_iat_mean"), lit(0.95)).alias("latency_p95_ms"),
    count("*").alias("event_count"),
    _sum(when(col("label") != "BENIGN", lit(1)).otherwise(lit(0))).alias("anomaly_count")
)

# Compute checkpoint locations relative to this script so paths are portable
BASE_DIR = Path(__file__).resolve().parent
CHECKPOINT_BASE = BASE_DIR / "checkpoints"
CONSOLE_CP = (CHECKPOINT_BASE / "network_console").resolve()
INFLUX_GLOBAL_CP = (CHECKPOINT_BASE / "network_influx_global").resolve()
INFLUX_PORT_CP = (CHECKPOINT_BASE / "network_influx_by_port").resolve()

# Ensure checkpoint directories exist (Spark may create them but being explicit is helpful)
CONSOLE_CP.mkdir(parents=True, exist_ok=True)
INFLUX_GLOBAL_CP.mkdir(parents=True, exist_ok=True)
INFLUX_PORT_CP.mkdir(parents=True, exist_ok=True)

# Use file:// URI form for Spark checkpointLocation
CONSOLE_CP_URI = CONSOLE_CP.as_uri()
INFLUX_GLOBAL_CP_URI = INFLUX_GLOBAL_CP.as_uri()
INFLUX_PORT_CP_URI = INFLUX_PORT_CP.as_uri()

def to_utc_naive(ts):
    """Convert Pandas Timestamp or datetime to naive UTC datetime without requiring pytz."""
    if ts is None:
        return None
    # Try Pandas-aware path first
    tz_attr = getattr(ts, 'tz', None)
    if tz_attr is not None:
        # Pandas Timestamp with timezone info
        return ts.tz_convert('UTC').to_pydatetime().replace(tzinfo=None)
    # Fallback: Python datetime or Pandas Timestamp without tz
    py_dt = ts.to_pydatetime() if hasattr(ts, 'to_pydatetime') else ts
    if getattr(py_dt, 'tzinfo', None) is None:
        local = ZoneInfo('Asia/Ho_Chi_Minh')  # adjust if needed
        return py_dt.replace(tzinfo=local).astimezone(timezone.utc).replace(tzinfo=None)
    return py_dt.astimezone(timezone.utc).replace(tzinfo=None)


def write_global_to_influx(batch_df, batch_id):
    try:
        print(f"[INFO] Global Batch {batch_id}: Processing...")
        if batch_df.isEmpty():
            print(f"[WARN] Global Batch {batch_id}: Empty - skipping")
            return
        
        out = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "avg_bandwidth_bps", "fwd_bps", "bwd_bps", "fwd_pps", "bwd_pps",
            "latency_p95_ms", "latency_max_ms", "jitter_ms", "rst_rate", "syn_rate",
            "packet_size_mean", "packet_size_std", "packet_size_var",
            "active_mean", "idle_mean", "init_win_bytes_fwd", "init_win_bytes_bwd",
            "subflow_fwd_packets", "subflow_bwd_packets", "down_up_ratio",
            "event_count", "anomaly_count"
        )
        pdf = out.toPandas()
        print(f"[INFO] Global Batch {batch_id}: Got {len(pdf)} rows")

        client = InfluxDBClient(url="http://localhost:8086", token="my-super-token", org="telecom")
        write_api = client.write_api(write_options=SYNCHRONOUS)
        bucket = "network_metrics"

        points = []
        for idx, r in pdf.iterrows():
            window_time = to_utc_naive(r["window_end"])
            print(f"[DEBUG] Global window_end: {r['window_end']} -> UTC: {window_time}")
            
            p = (Point("network_agg")
                 .time(window_time, WritePrecision.NS)
                 .field("avg_bandwidth_bps", float(r.get("avg_bandwidth_bps", 0.0)) if r.get("avg_bandwidth_bps") is not None else 0.0)
                 .field("fwd_bps", float(r.get("fwd_bps", 0.0)) if r.get("fwd_bps") is not None else 0.0)
                 .field("bwd_bps", float(r.get("bwd_bps", 0.0)) if r.get("bwd_bps") is not None else 0.0)
                 .field("fwd_pps", float(r.get("fwd_pps", 0.0)) if r.get("fwd_pps") is not None else 0.0)
                 .field("bwd_pps", float(r.get("bwd_pps", 0.0)) if r.get("bwd_pps") is not None else 0.0)
                 .field("latency_p95_ms", float(r.get("latency_p95_ms", 0.0)) if r.get("latency_p95_ms") is not None else 0.0)
                .field("latency_max_ms", float(r.get("latency_max_ms", 0.0)) if r.get("latency_max_ms") is not None else 0.0)
                 .field("jitter_ms", float(r.get("jitter_ms", 0.0)) if r.get("jitter_ms") is not None else 0.0)
                 .field("rst_rate", float(r.get("rst_rate", 0.0)) if r.get("rst_rate") is not None else 0.0)
                 .field("syn_rate", float(r.get("syn_rate", 0.0)) if r.get("syn_rate") is not None else 0.0)
                 .field("packet_size_mean", float(r.get("packet_size_mean", 0.0)) if r.get("packet_size_mean") is not None else 0.0)
                 .field("packet_size_std", float(r.get("packet_size_std", 0.0)) if r.get("packet_size_std") is not None else 0.0)
                 .field("packet_size_var", float(r.get("packet_size_var", 0.0)) if r.get("packet_size_var") is not None else 0.0)
                 .field("active_mean", float(r.get("active_mean", 0.0)) if r.get("active_mean") is not None else 0.0)
                 .field("idle_mean", float(r.get("idle_mean", 0.0)) if r.get("idle_mean") is not None else 0.0)
                 .field("init_win_bytes_fwd", float(r.get("init_win_bytes_fwd", 0.0)) if r.get("init_win_bytes_fwd") is not None else 0.0)
                 .field("init_win_bytes_bwd", float(r.get("init_win_bytes_bwd", 0.0)) if r.get("init_win_bytes_bwd") is not None else 0.0)
                 .field("subflow_fwd_packets", float(r.get("subflow_fwd_packets", 0.0)) if r.get("subflow_fwd_packets") is not None else 0.0)
                 .field("subflow_bwd_packets", float(r.get("subflow_bwd_packets", 0.0)) if r.get("subflow_bwd_packets") is not None else 0.0)
                 .field("down_up_ratio", float(r.get("down_up_ratio", 0.0)) if r.get("down_up_ratio") is not None else 0.0)
                 .field("event_count", int(r.get("event_count", 0)))
                 .field("anomaly_count", int(r.get("anomaly_count", 0))))
            points.append(p)
        
        # Write all points at once
        write_api.write(bucket=bucket, record=points)
        
        client.close()
        print(f"[SUCCESS] Global Batch {batch_id}: Written to InfluxDB successfully!")
    except Exception as e:
        print(f"[ERROR] Global Batch {batch_id}: {e}")
        import traceback
        traceback.print_exc()


def write_port_to_influx(batch_df, batch_id):
    try:
        print(f"[INFO] Port Batch {batch_id}: Processing...")
        if batch_df.isEmpty():
            print(f"[WARN] Port Batch {batch_id}: Empty - skipping")
            return

        out = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("destination_port").cast("string").alias("destination_port"),
            "fwd_bps", "bwd_bps", "latency_p95_ms", "event_count", "anomaly_count"
        )
        pdf = out.toPandas()
        print(f"[INFO] Port Batch {batch_id}: Got {len(pdf)} rows")

        client = InfluxDBClient(url="http://localhost:8086", token="my-super-token", org="telecom")
        write_api = client.write_api(write_options=SYNCHRONOUS)
        bucket = "network_metrics"

        points = []
        for idx, r in pdf.iterrows():
            window_time = to_utc_naive(r["window_end"])
            print(f"[DEBUG] Port window_end: {r['window_end']} -> UTC: {window_time} | dport={r['destination_port']}")

            p = (Point("network_by_port")
                 .tag("destination_port", str(r.get("destination_port", "unknown")))
                 .time(window_time, WritePrecision.NS)
                 .field("fwd_bps", float(r.get("fwd_bps", 0.0)) if r.get("fwd_bps") is not None else 0.0)
                 .field("bwd_bps", float(r.get("bwd_bps", 0.0)) if r.get("bwd_bps") is not None else 0.0)
                 .field("latency_p95_ms", float(r.get("latency_p95_ms", 0.0)) if r.get("latency_p95_ms") is not None else 0.0)
                 .field("event_count", int(r.get("event_count", 0)))
                 .field("anomaly_count", int(r.get("anomaly_count", 0))))
            points.append(p)

        write_api.write(bucket=bucket, record=points)
        client.close()
        print(f"[SUCCESS] Port Batch {batch_id}: Written to InfluxDB successfully!")
    except Exception as e:
        print(f"[ERROR] Port Batch {batch_id}: {e}")
        import traceback
        traceback.print_exc()

q_console = (
     global_agg.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", "false")
         .option("checkpointLocation", CONSOLE_CP_URI)
         .trigger(processingTime="10 seconds")
         .start()
)

q_influx_global = (
     global_agg.writeStream
         .outputMode("update")
         .foreachBatch(write_global_to_influx)
         .option("checkpointLocation", INFLUX_GLOBAL_CP_URI)
         .trigger(processingTime="10 seconds")
         .start()
)

q_influx_port = (
     port_agg.writeStream
         .outputMode("update")
         .foreachBatch(write_port_to_influx)
         .option("checkpointLocation", INFLUX_PORT_CP_URI)
         .trigger(processingTime="10 seconds")
         .start()
)

spark.streams.awaitAnyTermination()



# spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --conf spark.pyspark.python=py --conf spark.pyspark.driver.python=py consumer_spark.py