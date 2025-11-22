import pandas as pd, time, json, random, math
from kafka import KafkaProducer

csv_file = 'MachineLearningCVE/Monday-WorkingHours.pcap_ISCX.csv'  # Normal traffic

df = pd.read_csv(csv_file)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def safe_float(v):
    try:
        f = float(v)
        if math.isfinite(f):
            return f
        return None
    except Exception:
        return None


def safe_int(v):
    try:
        return int(float(v))
    except Exception:
        return None


def send_stream():
    for _, row in df.iterrows():
        # Build enriched message with key metrics used by the consumer and Grafana
        msg = {
            # Identity / grouping
            'destination_port': safe_int(row.get(' Destination Port')),

            # Durations & rates
            'flow_duration': safe_float(row.get(' Flow Duration')),  # microseconds in CICIDS2017
            'flow_bytes_per_sec': safe_float(row.get('Flow Bytes/s')),
            'flow_packets_per_sec': safe_float(row.get(' Flow Packets/s')),
            'fwd_packets_per_sec': safe_float(row.get(' Fwd Packets/s')),
            'bwd_packets_per_sec': safe_float(row.get(' Bwd Packets/s')),

            # Packet totals and sizes
            'total_fwd_packets': safe_int(row.get(' Total Fwd Packets')),
            'total_bwd_packets': safe_int(row.get(' Total Backward Packets')),
            'total_length_fwd': safe_float(row.get(' Total Length of Fwd Packets')),
            'total_length_bwd': safe_float(row.get(' Total Length of Bwd Packets')),
            'packet_length_mean': safe_float(row.get(' Packet Length Mean')),
            'packet_length_std': safe_float(row.get(' Packet Length Std')),
            'packet_length_min': safe_float(row.get(' Min Packet Length')),
            'packet_length_max': safe_float(row.get(' Max Packet Length')),

            # Inter-arrival times (ms)
            'fwd_iat_mean': safe_float(row.get(' Fwd IAT Mean')),
            'fwd_iat_std': safe_float(row.get(' Fwd IAT Std')),
            'flow_iat_mean': safe_float(row.get(' Flow IAT Mean')),
            'flow_iat_std': safe_float(row.get(' Flow IAT Std')),
            'flow_iat_max': safe_float(row.get(' Flow IAT Max')),

            # Flags
            'psh_flag_count': safe_int(row.get(' PSH Flag Count')),
            'syn_flag_count': safe_int(row.get(' SYN Flag Count')),
            'rst_flag_count': safe_int(row.get(' RST Flag Count')),
            'ack_flag_count': safe_int(row.get(' ACK Flag Count')),
            'ece_flag_count': safe_int(row.get(' ECE Flag Count')),
            'cwe_flag_count': safe_int(row.get(' CWE Flag Count')),

            # Active/Idle
            'active_mean': safe_float(row.get(' Active Mean')),
            'idle_mean': safe_float(row.get(' Idle Mean')),

            # Congestion-related
            'init_win_bytes_fwd': safe_int(row.get(' Init_Win_bytes_forward')),
            'init_win_bytes_bwd': safe_int(row.get(' Init_Win_bytes_backward')),

            # Subflows
            'subflow_fwd_packets': safe_int(row.get(' Subflow Fwd Packets')),
            'subflow_fwd_bytes': safe_int(row.get(' Subflow Fwd Bytes')),
            'subflow_bwd_packets': safe_int(row.get(' Subflow Bwd Packets')),
            'subflow_bwd_bytes': safe_int(row.get(' Subflow Bwd Bytes')),

            # Label
            'label': str(row.get(' Label')).strip() if row.get(' Label') is not None else 'UNKNOWN',
        }
        producer.send('network-metrics', value=msg)
        time.sleep(0.05)  # 20 events/s

if __name__ == "__main__":
    print("🔄 Producer running in LOOP mode...")
    print("📊 Sending data continuously for realtime monitoring")
    print("⏹️  Press Ctrl+C to stop")
    
    loop_count = 0
    try:
        while True:
            loop_count += 1
            print(f"\n[Loop {loop_count}] Starting to send {len(df)} records...")
            send_stream()
            print(f"[Loop {loop_count}] ✅ Completed. Restarting in 2 seconds...")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n\n⏹️  Producer stopped by user")
        producer.close()
