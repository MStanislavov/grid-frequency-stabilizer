package com.gridstabilizer.audit;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "audit_records", schema = "audit")
public class AuditRecord {

    @Id
    @Column(name = "event_id")
    private String eventId;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "source_service", nullable = false)
    private String sourceService;

    @Column(name = "correlation_id", nullable = false)
    private String correlationId;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "event_timestamp", nullable = false)
    private Instant eventTimestamp;

    @Column(name = "ingested_at", nullable = false)
    private Instant ingestedAt;

    protected AuditRecord() {}

    public AuditRecord(String eventId, String eventType, String sourceService,
                       String correlationId, String payload, Instant eventTimestamp) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.sourceService = sourceService;
        this.correlationId = correlationId;
        this.payload = payload;
        this.eventTimestamp = eventTimestamp;
        this.ingestedAt = Instant.now();
    }

    public String getEventId() { return eventId; }
    public String getEventType() { return eventType; }
    public String getSourceService() { return sourceService; }
    public String getCorrelationId() { return correlationId; }
    public String getPayload() { return payload; }
    public Instant getEventTimestamp() { return eventTimestamp; }
    public Instant getIngestedAt() { return ingestedAt; }
}
