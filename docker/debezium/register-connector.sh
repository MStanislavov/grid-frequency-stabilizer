#!/bin/bash
# Register the Debezium PostgreSQL connector for the outbox table.
# Run this after all containers are healthy:
#   ./register-connector.sh

set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

echo "Waiting for Kafka Connect to be ready..."
until curl -sf "${CONNECT_URL}/connectors" > /dev/null 2>&1; do
    sleep 2
done

echo "Registering outbox connector..."
curl -sf -X POST "${CONNECT_URL}/connectors" \
    -H "Content-Type: application/json" \
    -d @- <<'EOF'
{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "gfs",
    "database.password": "gfs-secret",
    "database.dbname": "gridstabilizer",
    "topic.prefix": "gfs",
    "schema.include.list": "orchestrator",
    "table.include.list": "orchestrator.outbox",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_outbox_publication",
    "publication.autocreate.mode": "filtered",
    "slot.name": "debezium_outbox",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.fields.additional.placement": "type:header:eventType",
    "transforms.outbox.route.topic.replacement": "corrections",
    "transforms.outbox.table.field.event.id": "id",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.payload": "payload",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081"
  }
}
EOF

echo ""
echo "Connector registered. Status:"
curl -sf "${CONNECT_URL}/connectors/outbox-connector/status" | python3 -m json.tool 2>/dev/null || \
    curl -sf "${CONNECT_URL}/connectors/outbox-connector/status"
