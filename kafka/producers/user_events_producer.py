"""
User Behaviour Producer
Emits clickstream and session events to the user_events Kafka topic.
Event rate: configurable via USER_EVENTS_PER_SECOND (default: 50)

Event types:
  page_view, product_view, add_to_cart, remove_from_cart,
  wishlist_add, search, checkout_start, checkout_complete, session_start, session_end
"""

import os
import time
import random
import uuid
from faker import Faker
from base_producer import BaseProducer, TOPICS

fake = Faker("en_GB")

PRODUCT_IDS = [f"PROD-{str(i).zfill(3)}" for i in range(1, 16)]
CUSTOMER_IDS = [f"CUST-{str(i).zfill(4)}" for i in range(1, 1001)]

DEVICE_TYPES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.55, 0.35, 0.10]

REFERRERS = [
    "https://google.com/search",
    "https://facebook.com",
    "https://instagram.com",
    "direct",
    "email_campaign",
    "https://twitter.com",
    "affiliate_partner",
    None,
]

EVENT_TYPES = [
    "page_view",
    "product_view",
    "add_to_cart",
    "remove_from_cart",
    "wishlist_add",
    "search",
    "checkout_start",
    "checkout_complete",
    "session_start",
    "session_end",
]

# Weighted probabilities — page_view and product_view are most common
EVENT_WEIGHTS = [0.30, 0.25, 0.15, 0.05, 0.05, 0.08, 0.04, 0.03, 0.03, 0.02]

SEARCH_TERMS = [
    "wireless headphones", "running shoes", "coffee maker", "yoga mat",
    "gaming mouse", "laptop stand", "protein powder", "water bottle",
    "smart watch", "air purifier", "mechanical keyboard", "scented candles",
]

PAGE_URLS = [
    "/", "/products", "/products/electronics", "/products/sports",
    "/products/kitchen", "/cart", "/checkout", "/account", "/wishlist",
    "/search", "/sale", "/new-arrivals",
]

# Active sessions pool — mimics concurrent sessions
_sessions: dict[str, dict] = {}


def get_or_create_session(customer_id: str) -> dict:
    """Return an existing session or start a new one."""
    if customer_id not in _sessions or random.random() < 0.05:
        _sessions[customer_id] = {
            "session_id": f"SES-{uuid.uuid4().hex[:16].upper()}",
            "device":     random.choices(DEVICE_TYPES, weights=DEVICE_WEIGHTS)[0],
            "referrer":   random.choice(REFERRERS),
        }
    return _sessions[customer_id]


def generate_user_event() -> tuple[str, dict]:
    customer_id = random.choice(CUSTOMER_IDS)
    # 15% anonymous users
    if random.random() < 0.15:
        customer_id = f"ANON-{uuid.uuid4().hex[:8].upper()}"

    session = get_or_create_session(customer_id)
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0]

    product_id = None
    page_url = random.choice(PAGE_URLS)
    search_query = None

    if event_type in ("product_view", "add_to_cart", "remove_from_cart", "wishlist_add"):
        product_id = random.choice(PRODUCT_IDS)
        page_url = f"/products/{product_id.lower()}"

    if event_type == "search":
        search_query = random.choice(SEARCH_TERMS)
        page_url = f"/search?q={search_query.replace(' ', '+')}"

    if event_type in ("checkout_start", "checkout_complete"):
        page_url = "/checkout"

    event = {
        "event_id":         str(uuid.uuid4()),
        "event_type":       event_type,
        "customer_id":      customer_id,
        "session_id":       session["session_id"],
        "product_id":       product_id,
        "device_type":      session["device"],
        "page_url":         page_url,
        "referrer":         session["referrer"],
        "search_query":     search_query,
        "event_timestamp":  BaseProducer.now_iso(),
        "schema_version":   "1.0",
    }

    return session["session_id"], event   # Partition by session_id


def main():
    producer = BaseProducer("user-events-producer")
    topic = TOPICS["events"]
    rate = int(os.getenv("USER_EVENTS_PER_SECOND", 50))
    sleep_interval = 1.0 / rate

    producer.logger.info(
        "Starting user-events producer | topic=%s  rate=%d msg/s", topic, rate
    )

    try:
        while True:
            key, event = generate_user_event()
            producer.produce(topic=topic, key=key, value=event)

            if (producer.sent + producer.failed) % 500 == 0 and producer.sent > 0:
                producer.stats()

            time.sleep(sleep_interval)

    except KeyboardInterrupt:
        producer.logger.info("Shutting down user-events producer...")
    finally:
        producer.flush()
        producer.stats()


if __name__ == "__main__":
    main()
