#!/bin/bash
# Scenario 1: Kill generator-controller mid-processing, then restart.
# Invariant: No double-applied corrections after restart.
set -euo pipefail
COMPOSE_DIR="$(dirname "$0")/../docker"

echo "=== Fault Injection: Kill Generator Controller ==="
echo "Checking generator state before kill..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT total_corrections_applied, current_output FROM generator.generator_state;" 2>/dev/null || echo "(no state yet)"

echo ""
echo "Killing generator-controller..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" kill generator-controller

echo "Waiting 5 seconds (messages buffer in Kafka)..."
sleep 5

echo "Restarting generator-controller..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" up -d generator-controller

echo "Waiting 10 seconds for recovery..."
sleep 10

echo ""
echo "Checking generator state after restart..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT total_corrections_applied, current_output, last_correction_id FROM generator.generator_state;"

echo ""
echo "Checking for duplicate audit events..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT event_type, COUNT(*) FROM audit.audit_records WHERE event_type IN ('CORRECTION_APPLIED', 'CORRECTION_DUPLICATE') GROUP BY event_type;"

echo ""
echo "=== Expected: No CORRECTION_DUPLICATE events during normal replay ==="
echo "=== The idempotency store prevents double-apply after restart ==="
