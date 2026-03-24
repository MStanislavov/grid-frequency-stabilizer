package com.gridstabilizer.audit;

import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.stereotype.Controller;

import java.time.Instant;
import java.util.List;

@Controller
public class AuditGraphQlController {

    private final AuditRecordRepository repository;

    public AuditGraphQlController(AuditRecordRepository repository) {
        this.repository = repository;
    }

    @QueryMapping
    public List<AuditRecord> auditByCorrelationId(@Argument String correlationId) {
        return repository.findByCorrelationIdOrderByEventTimestamp(correlationId);
    }

    @QueryMapping
    public List<AuditRecord> auditByEventType(@Argument String eventType) {
        return repository.findByEventTypeOrderByEventTimestampDesc(eventType);
    }

    @QueryMapping
    public List<AuditRecord> auditByTimeRange(@Argument String startMs, @Argument String endMs) {
        Instant start = Instant.ofEpochMilli(Long.parseLong(startMs));
        Instant end = Instant.ofEpochMilli(Long.parseLong(endMs));
        return repository.findByEventTimestampBetweenOrderByEventTimestamp(start, end);
    }

    @QueryMapping
    public AuditRecord auditEvent(@Argument String eventId) {
        return repository.findById(eventId).orElse(null);
    }
}
