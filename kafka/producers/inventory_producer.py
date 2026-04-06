"""
Inventory Producer
Emits stock movement events to the inventory_delta Kafka topic.
Event rate: configurable via INVENTORY_EVENTS_PER_SECOND (default: 5)

Movement types:
  sale (-), restock (+), return (+), adjustment (+/-), write_off (-)
"""

import os
import time
import random
import uuid
from base_producer import BaseProducer, TOPICS

PRODUCTS = [
    {"id": "PROD-001", "name": "Wireless Headphones Pro",   "warehouse": "WH-LDN"},
    {"id": "PROD-002", "name": "Yoga Mat Premium",           "warehouse": "WH-MAN"},
    {"id": "PROD-003", "name": "Coffee Maker Deluxe",        "warehouse": "WH-LDN"},
    {"id": "PROD-004", "name": "Running Shoes X1",           "warehouse": "WH-BHM"},
    {"id": "PROD-005", "name": "Smart Watch Series 5",       "warehouse": "WH-LDN"},
    {"id": "PROD-006", "name": "Laptop Stand Adjustable",    "warehouse": "WH-MAN"},
    {"id": "PROD-007", "name": "Protein Powder 2kg",         "warehouse": "WH-BHM"},
    {"id": "PROD-008", "name": "Gaming Mouse RGB",           "warehouse": "WH-LDN"},
    {"id": "PROD-009", "name": "Insulated Water Bottle",     "warehouse": "WH-MAN"},
    {"id": "PROD-010", "name": "Scented Candle Set",         "warehouse": "WH-LDN"},
    {"id": "PROD-011", "name": "Mechanical Keyboard TKL",   "warehouse": "WH-LDN"},
    {"id": "PROD-012", "name": "Resistance Bands Set",       "warehouse": "WH-BHM"},
    {"id": "PROD-013", "name": "Air Purifier Compact",       "warehouse": "WH-MAN"},
    {"id": "PROD-014", "name": "Bamboo Cutting Board",       "warehouse": "WH-LDN"},
    {"id": "PROD-015", "name": "Portable Charger 20000mAh", "warehouse": "WH-MAN"},
]

MOVEMENT_TYPES = ["sale", "restock", "return", "adjustment", "write_off"]
MOVEMENT_WEIGHTS = [0.55, 0.20, 0.12, 0.08, 0.05]

# Simulated current stock levels (mutable state)
_stock_levels: dict[str, int] = {p["id"]: random.randint(50, 500) for p in PRODUCTS}


def generate_inventory_event() -> tuple[str, dict]:
    product = random.choice(PRODUCTS)
    product_id = product["id"]
    movement_type = random.choices(MOVEMENT_TYPES, weights=MOVEMENT_WEIGHTS)[0]

    # Determine quantity delta based on movement type
    if movement_type == "sale":
        quantity_delta = -random.randint(1, 10)
    elif movement_type == "restock":
        quantity_delta = random.randint(50, 500)
    elif movement_type == "return":
        quantity_delta = random.randint(1, 5)
    elif movement_type == "adjustment":
        quantity_delta = random.randint(-20, 20)
    else:  # write_off
        quantity_delta = -random.randint(1, 15)

    # Update simulated stock (floor at 0)
    _stock_levels[product_id] = max(0, _stock_levels[product_id] + quantity_delta)
    stock_after = _stock_levels[product_id]

    movement_id = f"MOV-{uuid.uuid4().hex[:12].upper()}"

    event = {
        "event_id":         str(uuid.uuid4()),
        "movement_id":      movement_id,
        "movement_type":    movement_type,
        "product_id":       product_id,
        "product_name":     product["name"],
        "warehouse_id":     product["warehouse"],
        "quantity_delta":   quantity_delta,
        "stock_after":      stock_after,
        "low_stock_flag":   stock_after < 20,
        "event_timestamp":  BaseProducer.now_iso(),
        "schema_version":   "1.0",
    }

    return product_id, event   # Partition by product_id


def main():
    producer = BaseProducer("inventory-producer")
    topic = TOPICS["inventory"]
    rate = int(os.getenv("INVENTORY_EVENTS_PER_SECOND", 5))
    sleep_interval = 1.0 / rate

    producer.logger.info(
        "Starting inventory producer | topic=%s  rate=%d msg/s", topic, rate
    )

    try:
        while True:
            key, event = generate_inventory_event()
            producer.produce(topic=topic, key=key, value=event)

            if (producer.sent + producer.failed) % 100 == 0 and producer.sent > 0:
                producer.stats()

            time.sleep(sleep_interval)

    except KeyboardInterrupt:
        producer.logger.info("Shutting down inventory producer...")
    finally:
        producer.flush()
        producer.stats()


if __name__ == "__main__":
    main()
