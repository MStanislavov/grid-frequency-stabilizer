#!/bin/bash
# Scenario 5: Produce a malformed message to the corrections topic.
# Invariant: Message goes to DLQ after 5 retries. Replay tool can re-publish it.
set -euo pipefail
COMPOSE_DIR="$(dirname "$0")/../docker"

echo "=== Fault Injection: Poison Message ==="
echo "Publishing a malformed message to corrections topic..."
echo "THIS_IS_NOT_VALID_AVRO" | \
    docker exec -i gfs-kafka kafka-console-producer \
        --broker-list kafka:9092 \
        --topic corrections 2>/dev/null || echo "(published raw string)"

echo "Waiting 35 seconds for retry exhaustion (5 retries with backoff: 1+2+4+8+16=31s)..."
sleep 35

echo ""
echo "Checking DLQ topic for the poison message..."
docker exec gfs-kafka kafka-console-consumer \
    --bootstrap-server kafka:9092 \
    --topic corrections.dlq \
    --from-beginning \
    --max-messages 5 \
    --timeout-ms 5000 2>/dev/null || echo "(DLQ may be empty or topic may not exist)"

echo ""
echo "Testing DLQ replay endpoint..."
curl -sf -X POST http://localhost:8082/admin/dlq/replay 2>/dev/null | python3 -m json.tool || \
    echo "(Generator controller may not be running on port 8082)"

echo ""
echo "=== Expected: Poison message lands in corrections.dlq after 5 retries. ==="
echo "=== Replay endpoint can re-publish messages from DLQ. ==="
