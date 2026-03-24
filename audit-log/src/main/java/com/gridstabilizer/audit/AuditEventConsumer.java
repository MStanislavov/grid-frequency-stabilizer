package com.gridstabilizer.audit;

import com.gridstabilizer.messaging.CorrelationId;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.AuditEvent;
import com.gridstabilizer.messaging.avro.CorrectionCommand;
import com.gridstabilizer.messaging.avro.FrequencyReading;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

@Component
public class AuditEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(AuditEventConsumer.class);

    private final AuditRecordRepository repository;

    public AuditEventConsumer(AuditRecordRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = Topics.AUDIT_EVENTS, groupId = "audit-log-events")
    public void onAuditEvent(ConsumerRecord<String, AuditEvent> record) {
        AuditEvent event = record.value();
        CorrelationId.setInMdc(event.getCorrelationId());

        try {
            if (repository.existsById(event.getEventId())) {
                log.debug("Duplicate audit event {}, skipping", event.getEventId());
                return;
            }

            var auditRecord = new AuditRecord(
                    event.getEventId(),
                    event.getEventType().name(),
                    event.getSourceService(),
                    event.getCorrelationId(),
                    event.getPayload(),
                    Instant.ofEpochMilli(event.getTimestampMs())
            );
            repository.save(auditRecord);
            log.debug("Persisted audit event {} type={}", event.getEventId(), event.getEventType());
        } finally {
            CorrelationId.clearMdc();
        }
    }

    @KafkaListener(topics = Topics.FREQUENCY_READINGS, groupId = "audit-log-readings")
    public void onFrequencyReading(ConsumerRecord<String, FrequencyReading> record) {
        FrequencyReading reading = record.value();
        CorrelationId.setInMdc(reading.getCorrelationId());

        try {
            var auditRecord = new AuditRecord(
                    "audit-reading-" + reading.getReadingId(),
                    "FREQUENCY_READING",
                    "frequency-sensor",
                    reading.getCorrelationId(),
                    String.format("{\"readingId\":\"%s\",\"sensorId\":\"%s\",\"frequencyHz\":%.4f}",
                            reading.getReadingId(), reading.getSensorId(), reading.getFrequencyHz()),
                    Instant.ofEpochMilli(reading.getTimestampMs())
            );
            repository.save(auditRecord);
        } finally {
            CorrelationId.clearMdc();
        }
    }

    @KafkaListener(topics = Topics.CORRECTIONS, groupId = "audit-log-corrections")
    public void onCorrection(ConsumerRecord<String, CorrectionCommand> record) {
        CorrectionCommand command = record.value();
        CorrelationId.setInMdc(command.getCorrelationId());

        try {
            var auditRecord = new AuditRecord(
                    "audit-corr-" + command.getCorrectionId(),
                    "CORRECTION_COMPUTED",
                    "control-orchestrator",
                    command.getCorrelationId(),
                    String.format("{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"avgFreq\":%.3f,\"readings\":%d}",
                            command.getCorrectionId(), command.getCorrectionMagnitude(),
                            command.getAverageFrequencyHz(), command.getReadingCount()),
                    Instant.ofEpochMilli(command.getTimestampMs())
            );
            repository.save(auditRecord);
        } finally {
            CorrelationId.clearMdc();
        }
    }
}
