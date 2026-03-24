package com.gridstabilizer.orchestrator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * Transactional outbox row. Written in the same DB transaction as the correction decision.
 * Debezium CDC captures inserts via Postgres WAL and routes them to the corrections Kafka topic
 * using the EventRouter SMT.
 *
 * Column mapping follows Debezium's outbox EventRouter expectations:
 * - id:           unique event ID
 * - aggregate_id: Kafka message key (correctionId)
 * - type:         event type header
 * - payload:      serialized event payload (Avro-compatible JSON)
 */
@Entity
@Table(name = "outbox", schema = "orchestrator")
public class OutboxEvent {

    @Id
    @Column(name = "id", nullable = false)
    private String id;

    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;

    @Column(name = "type", nullable = false)
    private String type;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected OutboxEvent() {}

    public OutboxEvent(String aggregateId, String type, String payload) {
        this.id = UUID.randomUUID().toString();
        this.aggregateId = aggregateId;
        this.type = type;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    public String getId() { return id; }
    public String getAggregateId() { return aggregateId; }
    public String getType() { return type; }
    public String getPayload() { return payload; }
    public Instant getCreatedAt() { return createdAt; }
}
