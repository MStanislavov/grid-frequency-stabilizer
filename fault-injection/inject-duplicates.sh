#!/bin/bash
# Scenario 3: Inject duplicate correction messages into the corrections topic.
# Invariant: Generator state unchanged (idempotency rejects duplicates).
set -euo pipefail
COMPOSE_DIR="$(dirname "$0")/../docker"

echo "=== Fault Injection: Duplicate Message Injection ==="
echo "Recording generator state before injection..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT total_corrections_applied, current_output, last_correction_id FROM generator.generator_state;"

LAST_CORR=$(docker exec gfs-postgres psql -U gfs -d gridstabilizer -t -c \
    "SELECT last_correction_id FROM generator.generator_state;" 2>/dev/null | tr -d ' ')
echo "Last correction ID: $LAST_CORR"

if [ -z "$LAST_CORR" ] || [ "$LAST_CORR" = "" ]; then
    echo "ERROR: No corrections applied yet. Run the system first."
    exit 1
fi

echo ""
echo "Injecting 5 duplicate messages for correction: $LAST_CORR"
for i in $(seq 1 5); do
    echo "{\"correctionId\":\"$LAST_CORR\",\"correctionMagnitude\":0.5,\"correlationId\":\"dup-test\"}" | \
        docker exec -i gfs-kafka kafka-console-producer \
            --broker-list kafka:9092 \
            --topic corrections \
            --property "key.serializer=org.apache.kafka.common.serialization.StringSerializer" \
            2>/dev/null || echo "(inject $i — may need Avro producer for full test)"
done

echo "Waiting 5 seconds for processing..."
sleep 5

echo ""
echo "Checking generator state after injection..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT total_corrections_applied, current_output, last_correction_id FROM generator.generator_state;"

echo ""
echo "Checking duplicate detection in audit log..."
docker exec gfs-postgres psql -U gfs -d gridstabilizer -c \
    "SELECT COUNT(*) AS duplicate_events FROM audit.audit_records WHERE event_type = 'CORRECTION_DUPLICATE';"

echo ""
echo "=== Expected: Generator state unchanged. Duplicate audit events recorded. ==="
