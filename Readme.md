# QUICK START - Network Traffic Monitoring

## Yêu cầu đã cài đặt
- Docker (Kafka, InfluxDB, Grafana)
- Python 3.x với virtualenv
- Spark 3.5.0

---

## Khởi động hệ thống

''' bash start_all.sh '''

## Dừng hệ thống

''' bash stop_all.sh '''

## File quan trọng

| File | Mô tả |
|------|-------|
| `producer_loop.py` | Gửi data liên tục vào Kafka |
| `consumer_spark.py` | Spark Streaming → InfluxDB |
| `setup_grafana_final.py` | **Auto setup Grafana dashboard** |
| `check_influx_detailed.py` | Kiểm tra data trong InfluxDB |
| `check_kafka.py` | Kiểm tra Kafka topic |
| `docker-compose.yml` | Docker services config |

---

## Cấu hình

### InfluxDB
- URL: http://localhost:8086
- Org: `telecom`
- Bucket: `network_metrics`
- Token: `my-super-token`

### Grafana
- URL: http://localhost:3000
- User: `admin`
- Pass: `admin`

### Kafka
- Bootstrap Server: localhost:9092
- Topic: `network-metrics`

---

## 🛠️ Troubleshooting

### Dashboard hiển thị "No Data"

**1. Check Producer đang chạy:**
```bash
ps aux | grep producer_loop
```

**2. Check Consumer đang ghi data:**
```bash
tail -f /tmp/spark_consumer.log | grep SUCCESS
```
Phải thấy: `[SUCCESS] Batch X: Written to InfluxDB successfully!`

**3. Check InfluxDB có data:**
```bash
python check_influx_detailed.py
```

**4. Đổi time range trong Grafana:**
- Click time picker (góc trên phải)
- Chọn "Last 30 minutes" hoặc "Last 2 hours"
- Click Apply

### Consumer bị lỗi hoặc dừng

**Restart consumer:**
```bash
# Kill old process
pkill -9 -f consumer_spark

# Xóa checkpoint cũ (nếu cần)
rm -rf checkpoints/network_*

# Start lại
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  consumer_spark.py
```

### Producer hết data (CSV file đã đọc xong)

Producer loop sẽ tự động restart. Nếu dừng:
```bash
pkill -f producer_loop
python producer_loop.py
```

---

## Test với DDoS Traffic

### Đổi sang file DDoS:
1. Stop producer: `pkill -f producer_loop`
2. Edit `producer_loop.py`, dòng 5:
```python
csv_file = 'MachineLearningCVE/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv'
```
3. Start lại: `python producer_loop.py`
4. Sau 1-2 phút, panel **Anomaly Count** sẽ màu đỏ! 🚨

---

## Architecture

```
CSV Data
   ↓
Producer (Python) → Kafka → Spark Streaming → InfluxDB → Grafana
                     ↓                           ↓
                  Topic:             Bucket: network_metrics
              network-metrics
```

### Data Flow:
1. **Producer**: Đọc CSV → Gửi vào Kafka topic `network-metrics` (20 events/s)
2. **Spark Consumer**: 
   - Đọc từ Kafka
   - Window aggregation (1 phút)
   - Tính: avg_bandwidth, event_count, anomaly_count
   - Ghi vào InfluxDB mỗi 10 giây
3. **Grafana**: Query InfluxDB và hiển thị real-time charts

---

## Notes

- **Timezone**: Dashboard dùng UTC để khớp với InfluxDB
- **Checkpoints**: Lưu trong `./checkpoints/` (portable paths)
- **Auto-refresh**: Dashboard refresh mỗi 10 giây
- **Window**: Spark aggregation window = 1 phút
- **Trigger**: Spark micro-batch trigger = 10 giây

---

## Success Checklist

- [ ] Docker containers running (4 services)
- [ ] Producer running và in log
- [ ] Consumer running và thấy `[SUCCESS]` trong log
- [ ] InfluxDB có data (check với `check_influx_detailed.py`)
- [ ] Grafana dashboard hiển thị 3 biểu đồ
- [ ] Dashboard auto-refresh mỗi 10 giây

---
**Happy Monitoring!**
