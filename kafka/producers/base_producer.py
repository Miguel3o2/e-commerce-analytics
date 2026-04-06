"""
Shared configuration and base producer for all Kafka producers.
"""

import os
import json
import uuid
import logging
from datetime import datetime, timezone
from confluent_kafka import Producer, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:29092,localhost:29093,localhost:29094"
    ),
    "acks": "all",                    # Wait for all ISR replicas
    "retries": 5,
    "retry.backoff.ms": 500,
    "compression.type": "lz4",
    "batch.size": 65536,              # 64 KB batch
    "linger.ms": 10,                  # Wait up to 10ms to fill batch
}

TOPICS = {
    "orders":    os.getenv("KAFKA_TOPIC_ORDERS", "orders_raw"),
    "events":    os.getenv("KAFKA_TOPIC_USER_EVENTS", "user_events"),
    "inventory": os.getenv("KAFKA_TOPIC_INVENTORY", "inventory_delta"),
}


class BaseProducer:
    """Base Kafka producer with delivery callbacks and metrics."""

    def __init__(self, name: str):
        self.name = name
        self.logger = logging.getLogger(name)
        self.producer = Producer(KAFKA_CONFIG)
        self.sent = 0
        self.failed = 0

    def _delivery_callback(self, err, msg):
        if err:
            self.failed += 1
            self.logger.error(
                "Delivery failed | topic=%s partition=%s error=%s",
                msg.topic(), msg.partition(), err,
            )
        else:
            self.sent += 1

    def produce(self, topic: str, key: str, value: dict):
        try:
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(value).encode("utf-8"),
                callback=self._delivery_callback,
            )
            self.producer.poll(0)   # Trigger delivery callbacks without blocking
        except KafkaException as e:
            self.logger.error("Produce error: %s", e)
            self.failed += 1

    def flush(self):
        remaining = self.producer.flush(timeout=10)
        if remaining:
            self.logger.warning("%d messages not delivered after flush", remaining)

    def stats(self):
        self.logger.info(
            "Stats | sent=%d  failed=%d  success_rate=%.1f%%",
            self.sent,
            self.failed,
            100 * self.sent / max(self.sent + self.failed, 1),
        )

    @staticmethod
    def event_id() -> str:
        return str(uuid.uuid4())

    @staticmethod
    def now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()
