from influxdb_client import InfluxDBClient
from datetime import datetime, timedelta

client = InfluxDBClient(
    url="http://localhost:8086",
    token="my-super-token",
    org="telecom"
)

query_api = client.query_api()

# Query với timeframe rộng hơn
query = '''
from(bucket: "network_metrics")
  |> range(start: -24h)
  |> filter(fn: (r) => r._measurement == "network_agg")
'''

print("🔍 Kiểm tra dữ liệu trong 24h qua...")
print("=" * 80)

result = query_api.query(query)

if not result:
    print("❌ KHÔNG CÓ DỮ LIỆU trong 24h")
    print("\n🔧 Nguyên nhân có thể:")
    print("1. Spark chưa ghi vào InfluxDB (có lỗi)")
    print("2. Token/Bucket sai")
    print("3. write_to_influx() function có lỗi")
else:
    print("✅ CÓ DỮ LIỆU!")
    print()
    
    records_by_time = {}
    for table in result:
        for record in table.records:
            time_str = record.get_time().strftime("%Y-%m-%d %H:%M:%S")
            field = record.get_field()
            value = record.get_value()
            
            if time_str not in records_by_time:
                records_by_time[time_str] = {}
            records_by_time[time_str][field] = value
    
    print(f"📊 Tổng số timestamps: {len(records_by_time)}")
    print()
    
    # Hiển thị 5 records mới nhất
    print("📝 5 records mới nhất:")
    for i, (time_str, fields) in enumerate(sorted(records_by_time.items(), reverse=True)[:5]):
        print(f"\n{i+1}. Time: {time_str}")
        for field, value in fields.items():
            print(f"   {field}: {value}")
    
    # Kiểm tra timeframe
    times = sorted([datetime.fromisoformat(t.replace('Z', '+00:00')) if 'Z' in t else datetime.strptime(t, "%Y-%m-%d %H:%M:%S") for t in records_by_time.keys()])
    if times:
        oldest = times[0]
        newest = times[-1]
        print(f"\n⏰ Timeframe:")
        print(f"   Oldest: {oldest}")
        print(f"   Newest: {newest}")
        
        now = datetime.now(oldest.tzinfo) if oldest.tzinfo else datetime.now()
        age = now - newest
        print(f"\n⚠️  Dữ liệu mới nhất cách đây: {age}")
        
        if age > timedelta(minutes=5):
            print("   ❌ Dữ liệu CŨ hơn 5 phút! Spark có thể đã dừng ghi.")
        else:
            print("   ✅ Dữ liệu MỚI - Spark đang ghi bình thường")

client.close()

print("\n" + "=" * 80)
print("💡 VẤN ĐỀ GRAFANA:")
print("Nếu có dữ liệu nhưng Grafana hiện 'No data', check:")
print("1. Time range trong Grafana (góc trên phải)")
print("2. Query trong panel có đúng không")
print("3. Refresh dashboard")
