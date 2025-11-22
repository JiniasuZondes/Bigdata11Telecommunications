#!/bin/bash
# STOP ALL SERVICES - Real-time Network Traffic Monitoring System
# Usage: bash stop_all.sh

echo "=========================================="
echo "⏹️  STOPPING TELECOM REALTIME MONITORING"
echo "=========================================="
echo ""

# Step 1: Stop Spark consumer
echo "[1/4] Stopping Spark consumer..."
pkill -9 -f consumer_spark.py || true
echo "✅ Spark consumer stopped"

# Step 2: Stop Kafka producer
echo ""
echo "[2/4] Stopping Kafka producer..."
pkill -9 -f producer_loop.py || true
pkill -9 -f producer.py || true
echo "✅ Producer stopped"

# Step 3: Stop Docker containers
echo ""
echo "[3/4] Stopping Docker containers..."
cd /mnt/d/Projects/telecom-realtime
docker-compose down
echo "✅ Docker containers stopped"

# Step 4: Clean up checkpoints (optional)
echo ""
echo "[4/4] Cleaning checkpoints (optional)..."
read -p "Do you want to clean Spark checkpoints? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    rm -rf /mnt/d/Projects/telecom-realtime/checkpoints/network_*
    echo "✅ Checkpoints cleaned"
else
    echo "⏭️  Checkpoints preserved"
fi

echo ""
echo "=========================================="
echo "✅ ALL SERVICES STOPPED!"
echo "=========================================="
echo ""
echo "💡 To start again:"
echo "  bash start_all.sh"
echo ""
