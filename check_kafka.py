from kafka import KafkaConsumer
import json

# Kiem tra xem Kafka co data khong
consumer = KafkaConsumer(
    'network-metrics',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',  # Doc message moi nhat
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=5000  # Timeout 5s
)

print("[INFO] Dang lang nghe Kafka topic 'network-metrics' trong 5 giay...")
print("=" * 60)

count = 0
for message in consumer:
    count += 1
    print(f"[Message {count}]")
    print(f"   Offset: {message.offset}")
    print(f"   Label: {message.value.get('label', 'N/A')}")
    print(f"   Destination Port: {message.value.get('destination_port', 'N/A')}")
    print()
    
    if count >= 5:  # Chi hien 5 messages
        break

if count == 0:
    print("[ERROR] Khong nhan duoc message nao tu Kafka!")
    print("[INFO] Producer co the chua chay hoac da chay xong het file CSV")
else:
    print(f"[SUCCESS] Da nhan {count} messages tu Kafka")

consumer.close()
