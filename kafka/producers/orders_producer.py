"""
Orders Producer
Emits checkout and payment events to the orders_raw Kafka topic.
Event rate: configurable via ORDERS_EVENTS_PER_SECOND env var (default: 10)

Event schema:
{
  "event_id":         str  UUID
  "event_type":       str  "order_placed" | "order_confirmed" | "order_shipped"
                           | "order_delivered" | "order_returned" | "order_cancelled"
  "order_id":         str
  "order_item_id":    str
  "customer_id":      str
  "product_id":       str
  "quantity":         int
  "unit_price":       float
  "discount_pct":     float
  "gross_revenue":    float
  "net_revenue":      float
  "payment_method":   str
  "delivery_country": str
  "order_status":     str
  "event_timestamp":  str  ISO 8601
  "schema_version":   str
}
"""

import os
import time
import random
import uuid
from faker import Faker
from base_producer import BaseProducer, TOPICS

fake = Faker("en_GB")
Faker.seed(42)

PRODUCTS = [
    {"id": "PROD-001", "name": "Wireless Headphones Pro", "category": "Electronics", "brand": "SoundMax", "price": 129.99},
    {"id": "PROD-002", "name": "Yoga Mat Premium", "category": "Sports", "brand": "FlexFit", "price": 49.99},
    {"id": "PROD-003", "name": "Coffee Maker Deluxe", "category": "Kitchen", "brand": "BrewKing", "price": 89.99},
    {"id": "PROD-004", "name": "Running Shoes X1", "category": "Sports", "brand": "SpeedStep", "price": 119.99},
    {"id": "PROD-005", "name": "Smart Watch Series 5", "category": "Electronics", "brand": "TechWear", "price": 249.99},
    {"id": "PROD-006", "name": "Laptop Stand Adjustable", "category": "Office", "brand": "DeskPro", "price": 39.99},
    {"id": "PROD-007", "name": "Protein Powder 2kg", "category": "Nutrition", "brand": "MuscleMax", "price": 54.99},
    {"id": "PROD-008", "name": "Gaming Mouse RGB", "category": "Electronics", "brand": "PixelGear", "price": 69.99},
    {"id": "PROD-009", "name": "Insulated Water Bottle", "category": "Sports", "brand": "HydroFlow", "price": 29.99},
    {"id": "PROD-010", "name": "Scented Candle Set", "category": "Home", "brand": "GlowCo", "price": 34.99},
    {"id": "PROD-011", "name": "Mechanical Keyboard TKL", "category": "Electronics", "brand": "TypeMaster", "price": 149.99},
    {"id": "PROD-012", "name": "Resistance Bands Set", "category": "Sports", "brand": "FlexFit", "price": 24.99},
    {"id": "PROD-013", "name": "Air Purifier Compact", "category": "Home", "brand": "CleanAir", "price": 199.99},
    {"id": "PROD-014", "name": "Bamboo Cutting Board", "category": "Kitchen", "brand": "NatureCook", "price": 22.99},
    {"id": "PROD-015", "name": "Portable Charger 20000mAh", "category": "Electronics", "brand": "PowerUp", "price": 44.99},
]

CUSTOMERS = [f"CUST-{str(i).zfill(4)}" for i in range(1, 1001)]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay", "bank_transfer"]
COUNTRIES = ["GB", "DE", "FR", "US", "NL", "SE", "IT", "ES", "PL", "AU"]
STATUS_FLOW = ["placed", "confirmed", "shipped", "delivered"]
OCCASIONAL_STATUSES = ["returned", "cancelled"]

# Weights: 80% normal flow, 10% returned, 10% cancelled
STATUS_WEIGHTS = [0.8, 0.1, 0.1]


def generate_order_event() -> tuple[str, dict]:
    product = random.choice(PRODUCTS)
    customer_id = random.choice(CUSTOMERS)
    order_id = f"ORD-{uuid.uuid4().hex[:10].upper()}"
    order_item_id = f"ITEM-{uuid.uuid4().hex[:12].upper()}"

    quantity = random.randint(1, 5)
    unit_price = product["price"]
    discount_pct = round(random.choice([0, 0, 0, 5, 10, 15, 20, 25]), 2)
    gross_revenue = round(unit_price * quantity, 2)
    net_revenue = round(gross_revenue * (1 - discount_pct / 100), 2)

    # Determine order status
    rand = random.random()
    if rand < 0.8:
        status = random.choice(STATUS_FLOW)
        event_type = f"order_{status}"
    elif rand < 0.9:
        status = "returned"
        event_type = "order_returned"
    else:
        status = "cancelled"
        event_type = "order_cancelled"

    event = {
        "event_id":         str(uuid.uuid4()),
        "event_type":       event_type,
        "order_id":         order_id,
        "order_item_id":    order_item_id,
        "customer_id":      customer_id,
        "product_id":       product["id"],
        "product_name":     product["name"],
        "category":         product["category"],
        "brand":            product["brand"],
        "quantity":         quantity,
        "unit_price":       unit_price,
        "discount_pct":     discount_pct,
        "gross_revenue":    gross_revenue,
        "net_revenue":      net_revenue,
        "payment_method":   random.choice(PAYMENT_METHODS),
        "delivery_country": random.choice(COUNTRIES),
        "order_status":     status,
        "event_timestamp":  BaseProducer.now_iso(),
        "schema_version":   "1.0",
    }

    return order_id, event   # Use order_id as partition key


def main():
    producer = BaseProducer("orders-producer")
    topic = TOPICS["orders"]
    rate = int(os.getenv("ORDERS_EVENTS_PER_SECOND", 10))
    sleep_interval = 1.0 / rate

    producer.logger.info(
        "Starting orders producer | topic=%s  rate=%d msg/s", topic, rate
    )

    try:
        while True:
            key, event = generate_order_event()
            producer.produce(topic=topic, key=key, value=event)

            # Log progress every 100 messages
            if (producer.sent + producer.failed) % 100 == 0 and producer.sent > 0:
                producer.stats()

            time.sleep(sleep_interval)

    except KeyboardInterrupt:
        producer.logger.info("Shutting down orders producer...")
    finally:
        producer.flush()
        producer.stats()


if __name__ == "__main__":
    main()
