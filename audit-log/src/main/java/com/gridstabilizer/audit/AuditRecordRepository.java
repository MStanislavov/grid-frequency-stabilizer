package com.gridstabilizer.audit;

import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.List;

public interface AuditRecordRepository extends JpaRepository<AuditRecord, String> {

    List<AuditRecord> findByCorrelationIdOrderByEventTimestamp(String correlationId);

    List<AuditRecord> findByEventTypeOrderByEventTimestampDesc(String eventType);

    List<AuditRecord> findByEventTimestampBetweenOrderByEventTimestamp(Instant start, Instant end);
}
