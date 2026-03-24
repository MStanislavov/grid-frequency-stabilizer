#!/bin/bash
# Scenario 4: Network partition between control-orchestrator and Kafka.
# Invariant: Outbox accumulates during partition; Debezium catches up after reconnect.
set -euo pipefail
COMPOSE_DIR="$(dirname "$0")/../docker"

echo "=== Fault Injection: Network Partition (Orchestrator <-> Kafka) ==="
echo "Recording outbox state before partition..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT COUNT(*) AS outbox_rows FROM orchestrator.outbox;" 2>/dev/null || echo "(outbox table may not exist yet)"

echo ""
echo "Disconnecting control-orchestrator from the Kafka network..."
docker network disconnect docker_default gfs-control-orchestrator 2>/dev/null || \
    echo "Note: Service may not be running or network name may differ"

echo "Partition active. Waiting 10 seconds..."
echo "(Orchestrator continues receiving readings via its own Kafka consumer cache,"
echo " but new outbox rows cannot be relayed to Kafka by Debezium)"
sleep 10

echo ""
echo "Checking outbox accumulation during partition..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT COUNT(*) AS outbox_rows FROM orchestrator.outbox;"

echo ""
echo "Reconnecting control-orchestrator to network..."
docker network connect docker_default gfs-control-orchestrator 2>/dev/null || \
    echo "Note: Reconnect may need manual network name adjustment"

echo "Waiting 15 seconds for Debezium CDC to catch up..."
sleep 15

echo ""
echo "Checking Debezium connector status..."
curl -sf http://localhost:8083/connectors/outbox-connector/status 2>/dev/null | python3 -m json.tool || \
    echo "(Debezium connector may not be registered yet)"

echo ""
echo "=== Expected: Outbox rows accumulated during partition. ==="
echo "=== Debezium catches up after reconnect — no data loss. ==="
