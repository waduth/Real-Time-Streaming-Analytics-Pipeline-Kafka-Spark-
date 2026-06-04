#!/usr/bin/env bash
set -e

echo "==> Starting services..."
docker-compose up -d zookeeper kafka postgres redis

echo "==> Waiting for Kafka (15s)..."
sleep 15

echo "==> Creating Kafka topics..."
KAFKA_CONTAINER=$(docker-compose ps -q kafka)
docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists \
  --bootstrap-server localhost:9092 --topic raw-events --partitions 6 --replication-factor 1
docker exec $KAFKA_CONTAINER kafka-topics --create --if-not-exists \
  --bootstrap-server localhost:9092 --topic sentiment-results --partitions 6 --replication-factor 1

echo "==> Creating PostgreSQL schema..."
docker exec $(docker-compose ps -q postgres) psql -U admin -d sentiment_db -c "
  CREATE TABLE IF NOT EXISTS sentiment_aggregates (
    id            SERIAL PRIMARY KEY,
    window_start  TIMESTAMPTZ,
    window_end    TIMESTAMPTZ,
    source        TEXT,
    sentiment     TEXT,
    event_count   INTEGER,
    created_at    TIMESTAMPTZ DEFAULT NOW()
  );"

echo "==> Installing Python deps..."
pip install -r requirements.txt

echo ""
echo "Done! Start the pipeline:"
echo "  Terminal 1: python spark_jobs/sentiment_stream.py"
echo "  Terminal 2: python producer/event_producer.py"
echo "  Terminal 3: python consumer/event_consumer.py"
echo "  Terminal 4: uvicorn dashboard.server:app --port 8000"
echo ""
echo "  Dashboard → http://localhost:8000"
echo "  Kafka UI  → http://localhost:8080"
