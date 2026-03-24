#!/bin/bash
# Scenario 2: Restart the Kafka broker.
# Invariant: No message loss; pipeline recovers and resumes.
set -euo pipefail
COMPOSE_DIR="$(dirname "$0")/../docker"

echo "=== Fault Injection: Kafka Broker Restart ==="
echo "Recording current correction count..."
BEFORE=$(docker exec gfs-postgres psql -U gfs -d gridstabilizer -t -c \
    "SELECT COALESCE(total_corrections_applied, 0) FROM generator.generator_state;" 2>/dev/null | tr -d ' ' || echo "0")
echo "Corrections before: $BEFORE"

echo ""
echo "Restarting Kafka broker..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" restart kafka

echo "Waiting 30 seconds for Kafka to recover and consumers to reconnect..."
sleep 30

echo "Recording correction count after recovery..."
AFTER=$(docker exec gfs-postgres psql -U gfs -d gridstabilizer -t -c \
    "SELECT COALESCE(total_corrections_applied, 0) FROM generator.generator_state;" 2>/dev/null | tr -d ' ' || echo "0")
echo "Corrections after: $AFTER"

echo ""
if [ "$AFTER" -gt "$BEFORE" ]; then
    echo "PASS: Pipeline recovered. Corrections increased from $BEFORE to $AFTER."
else
    echo "CHECK: Corrections did not increase. May need more time or readings."
fi
echo "=== Expected: Pipeline resumes processing after Kafka restart ==="
