#!/usr/bin/env bash
set -euo pipefail

PRODUCERS_DIR="./kafka/producers"

echo "Installing producer dependencies..."
pip install -r "${PRODUCERS_DIR}/requirements.txt" --quiet

echo "Starting Kafka producers..."

ORDERS_EVENTS_PER_SECOND=10 \
python "${PRODUCERS_DIR}/orders_producer.py" &
ORDERS_PID=$!
echo "  Orders producer started  (PID ${ORDERS_PID})"

USER_EVENTS_PER_SECOND=50 \
python "${PRODUCERS_DIR}/user_events_producer.py" &
EVENTS_PID=$!
echo "  User events producer started (PID ${EVENTS_PID})"

INVENTORY_EVENTS_PER_SECOND=5 \
python "${PRODUCERS_DIR}/inventory_producer.py" &
INVENTORY_PID=$!
echo "  Inventory producer started   (PID ${INVENTORY_PID})"

echo ""
echo "All producers running. PIDs: orders=${ORDERS_PID} events=${EVENTS_PID} inventory=${INVENTORY_PID}"
echo "Monitor in Kafka UI: http://localhost:8080"
echo "Press Ctrl+C to stop all producers."

trap "echo 'Stopping all producers...'; kill ${ORDERS_PID} ${EVENTS_PID} ${INVENTORY_PID} 2>/dev/null; exit 0" INT TERM

wait
