package com.gridstabilizer.generator;

import com.gridstabilizer.idempotency.IdempotencyStore;
import com.gridstabilizer.messaging.CorrelationId;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.AuditEvent;
import com.gridstabilizer.messaging.avro.CorrectionCommand;
import com.gridstabilizer.messaging.avro.EventType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Component
public class CorrectionConsumer {

    private static final Logger log = LoggerFactory.getLogger(CorrectionConsumer.class);
    private static final String GENERATOR_ID = "generator-01";

    private final GeneratorStateRepository stateRepository;
    private final IdempotencyStore idempotencyStore;
    private final KafkaTemplate<?, ?> auditTemplate;

    public CorrectionConsumer(GeneratorStateRepository stateRepository,
                              IdempotencyStore idempotencyStore,
                              KafkaTemplate<?, ?> auditTemplate) {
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
            if (!idempotencyStore.checkAndRecord(command.getCorrectionId())) {
                log.info("Duplicate correction {}, skipping", command.getCorrectionId());
                publishAuditEvent(EventType.CORRECTION_DUPLICATE, correlationId, command, null);
                return;
            }

            GeneratorState state = stateRepository.findById(GENERATOR_ID)
                    .orElseGet(() -> stateRepository.save(new GeneratorState(GENERATOR_ID)));

            state.applyCorrection(command.getCorrectionId(), command.getCorrectionMagnitude());
            stateRepository.save(state);

            log.info("Applied correction {}: magnitude={}, newOutput={}",
                    command.getCorrectionId(), command.getCorrectionMagnitude(), state.getCurrentOutput());

            publishAuditEvent(EventType.CORRECTION_APPLIED, correlationId, command, state);
        } finally {
            CorrelationId.clearMdc();
        }
    }

    private void publishAuditEvent(EventType eventType, String correlationId,
                                   CorrectionCommand command, GeneratorState state) {
        String payload = state != null
                ? String.format("{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"newOutput\":%.4f,\"totalApplied\":%d}",
                        command.getCorrectionId(), command.getCorrectionMagnitude(),
                        state.getCurrentOutput(), state.getTotalCorrectionsApplied())
                : String.format("{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"reason\":\"duplicate\"}",
                        command.getCorrectionId(), command.getCorrectionMagnitude());

        var auditEvent = AuditEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(eventType)
                .setSourceService("generator-controller")
                .setCorrelationId(correlationId)
                .setPayload(payload)
                .setTimestampMs(System.currentTimeMillis())
                .build();

        var message = MessageBuilder.withPayload(auditEvent)
                .setHeader(KafkaHeaders.TOPIC, Topics.AUDIT_EVENTS)
                .setHeader(KafkaHeaders.KEY, correlationId)
                .setHeader(CorrelationId.HEADER_KEY,
                        correlationId.getBytes(StandardCharsets.UTF_8))
                .build();
        auditTemplate.send(message);
    }
}
