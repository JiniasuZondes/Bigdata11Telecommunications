#!/bin/bash
# START ALL SERVICES - Real-time Network Traffic Monitoring System
# Usage: bash start_all.sh

set -e

echo "=========================================="
echo "STARTING TELECOM REALTIME MONITORING"
echo "=========================================="
echo ""

# Step 1: Start Docker containers
echo "[1/4] Starting Docker containers (Kafka, Zookeeper, InfluxDB, Grafana)..."
cd /mnt/d/Projects/telecom-realtime
docker-compose up -d

echo "Waiting 10 seconds for services to initialize..."
sleep 10

# Check if Kafka is ready
echo "Checking Kafka availability..."
for i in {1..10}; do
  if docker exec telecom-realtime-kafka-1 kafka-topics --list --bootstrap-server localhost:9092 &>/dev/null; then
    echo "Kafka is ready!"
    break
  fi
  if [ $i -eq 10 ]; then
    echo "Kafka not ready after 30s"
    exit 1
  fi
  echo "  Waiting... ($i/10)"
  sleep 2
done

# Proactively ensure topic exists before starting producer/consumer
echo "Ensuring Kafka topic 'network-metrics' exists..."
docker exec telecom-realtime-kafka-1 kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic network-metrics \
  --partitions 1 \
  --replication-factor 1 || true

# Step 2: Start Kafka producer
echo ""
echo "[2/4] Starting Kafka producer (continuous loop)..."

# Activate virtual environment if exists
if [ -d ~/pyspark-env ]; then
  source ~/pyspark-env/bin/activate
  nohup python producer_loop.py > /tmp/producer.log 2>&1 &
else
  nohup python3 producer_loop.py > /tmp/producer.log 2>&1 &
fi

PRODUCER_PID=$!
echo "Producer started (PID: $PRODUCER_PID)"

echo "Waiting for producer to create Kafka topic..."
for i in {1..15}; do
  if docker exec telecom-realtime-kafka-1 kafka-topics --list --bootstrap-server localhost:9092 | grep -q "network-metrics"; then
    echo "Topic 'network-metrics' created!"
    break
  fi
  if [ $i -eq 15 ]; then
    echo "Topic not created after 30s"
    exit 1
  fi
  echo "  Waiting for topic... ($i/15)"
  sleep 2
done

# Step 3: Start Spark consumer
echo ""
echo "[3/4] Starting Spark Streaming consumer..."

# Activate virtual environment if exists
if [ -d ~/pyspark-env ]; then
  source ~/pyspark-env/bin/activate
  export PYSPARK_PYTHON=~/pyspark-env/bin/python
  export PYSPARK_DRIVER_PYTHON=~/pyspark-env/bin/python
  echo "Using virtual environment: ~/pyspark-env"
else
  export PYSPARK_PYTHON=$(which python3)
  export PYSPARK_DRIVER_PYTHON=$(which python3)
  echo " Using system Python (venv not found)"
fi

nohup spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf spark.pyspark.python=$PYSPARK_PYTHON \
  --conf spark.pyspark.driver.python=$PYSPARK_DRIVER_PYTHON \
  consumer_spark.py > /tmp/spark_consumer.log 2>&1 &

CONSUMER_PID=$!
echo "Spark consumer started (PID: $CONSUMER_PID)"

echo "Waiting 20 seconds for Spark to process first batches..."
sleep 20

# Step 4: Setup Grafana dashboard
echo ""
echo "[4/4] Setting up Grafana dashboard..."
python3 setup_grafana_final.py

echo ""
echo "=========================================="
echo "ALL SERVICES STARTED!"
echo "=========================================="
echo ""
echo "Service Status:"
echo "  - Docker containers: $(docker ps --filter name=telecom-realtime --format '{{.Names}}' | wc -l) running"
echo "  - Producer PID: $PRODUCER_PID"
echo "  - Consumer PID: $CONSUMER_PID"
echo ""
echo "Log files:"
echo "  - Producer: /tmp/producer.log"
echo "  - Consumer: /tmp/spark_consumer.log"
echo ""
echo "Access points:"
echo "  - Grafana: http://localhost:3000 (admin/admin)"
echo "  - InfluxDB: http://localhost:8086"
echo "  - Kafka: localhost:9092"
echo ""
echo "Monitor progress:"
echo "  tail -f /tmp/spark_consumer.log | grep 'SUCCESS'"
echo ""
echo "To stop all services:"
echo "  bash stop_all.sh"
echo ""
