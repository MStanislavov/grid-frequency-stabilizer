package com.gridstabilizer.generator;

import com.gridstabilizer.idempotency.IdempotencyStore;
import com.gridstabilizer.messaging.CorrelationId;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.AuditEvent;
import com.gridstabilizer.messaging.avro.CorrectionCommand;
import com.gridstabilizer.messaging.avro.EventType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Component
public class CorrectionConsumer {

    private static final Logger log = LoggerFactory.getLogger(CorrectionConsumer.class);
    private static final String GENERATOR_ID = "generator-01";

    private final GeneratorStateRepository stateRepository;
    private final IdempotencyStore idempotencyStore;
    private final KafkaTemplate<String, AuditEvent> auditTemplate;

    public CorrectionConsumer(GeneratorStateRepository stateRepository,
                              IdempotencyStore idempotencyStore,
                              KafkaTemplate<String, AuditEvent> auditTemplate) {
        this.stateRepository = stateRepository;
        this.idempotencyStore = idempotencyStore;
        this.auditTemplate = auditTemplate;
    }

    @KafkaListener(topics = Topics.CORRECTIONS, groupId = "generator-controller")
    @Transactional
    public void onCorrection(ConsumerRecord<String, CorrectionCommand> record) {
        CorrectionCommand command = record.value();
        String correlationId = CorrelationId.readFromHeaders(record.headers());
        if (correlationId == null) {
            correlationId = command.getCorrelationId();
        }
        CorrelationId.setInMdc(correlationId);

        try {
            // Idempotency check: if this correction ID has already been applied, skip it
            if (!idempotencyStore.checkAndRecord(command.getCorrectionId())) {
                log.info("Duplicate correction {}, skipping", command.getCorrectionId());
                publishDuplicateAuditEvent(correlationId, command);
                return;
            }

            // Apply the correction to generator state
            GeneratorState state = stateRepository.findById(GENERATOR_ID)
                    .orElseGet(() -> stateRepository.save(new GeneratorState(GENERATOR_ID)));

            state.applyCorrection(command.getCorrectionId(), command.getCorrectionMagnitude());
            stateRepository.save(state);

            log.info("Applied correction {}: magnitude={}, newOutput={}",
                    command.getCorrectionId(), command.getCorrectionMagnitude(), state.getCurrentOutput());

            publishAppliedAuditEvent(correlationId, command, state);
        } finally {
            CorrelationId.clearMdc();
        }
    }

    private void publishAppliedAuditEvent(String correlationId, CorrectionCommand command, GeneratorState state) {
        var auditEvent = AuditEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(EventType.CORRECTION_APPLIED)
                .setSourceService("generator-controller")
                .setCorrelationId(correlationId)
                .setPayload(String.format(
                        "{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"newOutput\":%.4f,\"totalApplied\":%d}",
                        command.getCorrectionId(), command.getCorrectionMagnitude(),
                        state.getCurrentOutput(), state.getTotalCorrectionsApplied()))
                .setTimestampMs(System.currentTimeMillis())
                .build();

        var auditRecord = new ProducerRecord<>(Topics.AUDIT_EVENTS, correlationId, auditEvent);
        CorrelationId.writeToHeaders(auditRecord.headers(), correlationId);
        auditTemplate.send(auditRecord);
    }

    private void publishDuplicateAuditEvent(String correlationId, CorrectionCommand command) {
        var auditEvent = AuditEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(EventType.CORRECTION_DUPLICATE)
                .setSourceService("generator-controller")
                .setCorrelationId(correlationId)
                .setPayload(String.format(
                        "{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"reason\":\"duplicate\"}",
                        command.getCorrectionId(), command.getCorrectionMagnitude()))
                .setTimestampMs(System.currentTimeMillis())
                .build();

        var auditRecord = new ProducerRecord<>(Topics.AUDIT_EVENTS, correlationId, auditEvent);
        CorrelationId.writeToHeaders(auditRecord.headers(), correlationId);
        auditTemplate.send(auditRecord);
    }
}
