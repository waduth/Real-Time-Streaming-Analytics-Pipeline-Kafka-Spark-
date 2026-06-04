"""
Kafka Consumer — reads enriched sentiment results and caches to Redis
for the dashboard WebSocket layer to serve at sub-200ms latency.
"""

import json, redis, logging
from kafka import KafkaConsumer
from config.settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_OUTPUT_TOPIC, KAFKA_GROUP_ID, REDIS_URL

logging.basicConfig(level=logging.INFO, format="%(asctime)s [CONSUMER] %(message)s")
logger = logging.getLogger(__name__)


def run_consumer():
    consumer = KafkaConsumer(
        KAFKA_OUTPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        max_poll_records=500,
    )

    r = redis.from_url(REDIS_URL, decode_responses=True)
    logger.info(f"Listening on topic: {KAFKA_OUTPUT_TOPIC}")

    for message in consumer:
        event = message.value
        sentiment = event.get("sentiment", "neutral")
        pipe = r.pipeline()
        pipe.incr(f"sentiment:{sentiment}")
        pipe.incr("sentiment:total")
        pipe.lpush("recent_events", json.dumps(event))
        pipe.ltrim("recent_events", 0, 99)
        pipe.execute()
        logger.debug(f"Processed {event.get('event_id')} → {sentiment}")


if __name__ == "__main__":
    run_consumer()
