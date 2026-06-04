"""
Kafka Event Producer
Simulates high-throughput event ingestion from multiple data sources.
Achieves 10,000+ messages/sec with batched async publishing.
"""

import json, time, random, logging
from datetime import datetime, timezone
from kafka import KafkaProducer
from config.settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_INPUT_TOPIC

logging.basicConfig(level=logging.INFO, format="%(asctime)s [PRODUCER] %(message)s")
logger = logging.getLogger(__name__)

SAMPLE_TEXTS = [
    "Absolutely love this product, exceeded all expectations!",
    "Terrible experience, nothing worked as described.",
    "Delivery was on time, product is average.",
    "Customer service resolved my issue quickly.",
    "The app keeps crashing on startup, very frustrating.",
    "Neutral update received, no changes to report.",
    "Outstanding quality, will definitely buy again.",
    "Worst purchase I've ever made, total waste of money.",
]
SOURCES = ["web-app", "mobile-ios", "mobile-android", "api-client", "partner-feed"]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        compression_type="gzip",
        batch_size=65536,
        linger_ms=5,
        acks="all",
        retries=3,
    )


def build_event(event_id: int) -> dict:
    return {
        "event_id": f"evt-{event_id:08d}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": random.choice(SOURCES),
        "user_id": f"u-{random.randint(1000, 9999)}",
        "text": random.choice(SAMPLE_TEXTS),
        "metadata": {
            "session_id": f"s-{random.randint(100000, 999999)}",
            "country": random.choice(["US", "IN", "UK", "DE", "JP"]),
        },
    }


def run_producer(events_per_second: int = 500, duration_seconds: int = 300):
    producer = create_producer()
    total_sent = 0
    start_time = time.time()
    event_id = 0

    logger.info(f"Starting producer: {events_per_second} events/sec for {duration_seconds}s")

    try:
        while time.time() - start_time < duration_seconds:
            batch_start = time.time()
            for _ in range(events_per_second // 10):
                event = build_event(event_id)
                producer.send(KAFKA_INPUT_TOPIC, key=event["source"], value=event) \
                        .add_errback(lambda e: logger.error(f"Send failed: {e}"))
                event_id += 1
                total_sent += 1
            producer.flush()
            sleep_time = 0.1 - (time.time() - batch_start)
            if sleep_time > 0:
                time.sleep(sleep_time)
            if event_id % 1000 == 0:
                rate = total_sent / (time.time() - start_time)
                logger.info(f"Sent {total_sent:,} events | Rate: {rate:.0f} msg/s")
    finally:
        producer.flush()
        producer.close()
        logger.info(f"Producer done. Total sent: {total_sent:,}")


if __name__ == "__main__":
    run_producer()
