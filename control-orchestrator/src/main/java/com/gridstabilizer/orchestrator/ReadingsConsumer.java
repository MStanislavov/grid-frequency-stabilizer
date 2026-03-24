package com.gridstabilizer.orchestrator;

import com.gridstabilizer.messaging.CorrelationId;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.AuditEvent;
import com.gridstabilizer.messaging.avro.EventType;
import com.gridstabilizer.messaging.avro.FrequencyReading;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Component
public class ReadingsConsumer {

    private static final Logger log = LoggerFactory.getLogger(ReadingsConsumer.class);

    private final WindowAggregator windowAggregator;
    private final ProportionalController controller;
    private final CorrectionDecisionRepository decisionRepository;
    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, AuditEvent> auditTemplate;

    public ReadingsConsumer(ControlProperties properties,
                            CorrectionDecisionRepository decisionRepository,
                            OutboxEventRepository outboxRepository,
                            KafkaTemplate<String, AuditEvent> auditTemplate) {
        this.windowAggregator = new WindowAggregator(properties.windowDurationMs());
        this.controller = new ProportionalController(properties.proportionalGain(), properties.nominalFrequency());
        this.decisionRepository = decisionRepository;
        this.outboxRepository = outboxRepository;
        this.auditTemplate = auditTemplate;
    }

    @KafkaListener(topics = Topics.FREQUENCY_READINGS, groupId = "control-orchestrator")
    public void onReading(ConsumerRecord<String, FrequencyReading> record) {
        FrequencyReading reading = record.value();
        String correlationId = CorrelationId.readFromHeaders(record.headers());
        CorrelationId.setInMdc(correlationId);

        try {
            var windowResult = windowAggregator.addReading(reading);
            if (windowResult != null) {
                processWindow(windowResult);
            }
        } finally {
            CorrelationId.clearMdc();
        }
    }

    @Scheduled(fixedDelay = 2500)
    public void flushStaleWindow() {
        var windowResult = windowAggregator.forceFlush();
        if (windowResult != null) {
            processWindow(windowResult);
        }
    }

    @Transactional
    protected void processWindow(WindowAggregator.WindowResult window) {
        double correction = controller.computeCorrection(window.averageFrequency());
        double deviation = controller.getDeviation(window.averageFrequency());

        String correctionId = "corr-" + window.windowStart();
        String correlationId = "window-" + window.windowStart();

        CorrelationId.setInMdc(correlationId);

        try {
            // Persist the correction decision
            var decision = new CorrectionDecision(
                    correctionId, window.windowStart(), window.windowEnd(),
                    window.averageFrequency(), deviation, correction,
                    window.readingCount(), correlationId
            );
            decisionRepository.save(decision);

            // Write to outbox table in the SAME transaction — Debezium CDC will
            // capture this insert from the Postgres WAL and route it to the
            // corrections Kafka topic via the EventRouter SMT.
            String outboxPayload = String.format(
                    "{\"correctionId\":\"%s\",\"windowStart\":%d,\"windowEnd\":%d,"
                    + "\"averageFrequencyHz\":%.6f,\"deviationHz\":%.6f,"
                    + "\"correctionMagnitude\":%.6f,\"readingCount\":%d,"
                    + "\"correlationId\":\"%s\",\"timestampMs\":%d}",
                    correctionId, window.windowStart(), window.windowEnd(),
                    window.averageFrequency(), deviation, correction,
                    window.readingCount(), correlationId, System.currentTimeMillis()
            );

            var outboxEvent = new OutboxEvent(correctionId, "CorrectionCommand", outboxPayload);
            outboxRepository.save(outboxEvent);

            // Audit event is still published directly (it's not part of the atomicity guarantee)
            publishAuditEvent(correlationId, correctionId, correction, window);

            log.info("Window [{}-{}]: {} readings, avgFreq={} Hz, deviation={}, correction={} -> outbox",
                    window.windowStart(), window.windowEnd(), window.readingCount(),
                    window.averageFrequency(), deviation, correction);
        } finally {
            CorrelationId.clearMdc();
        }
    }

    private void publishAuditEvent(String correlationId, String correctionId,
                                   double correction, WindowAggregator.WindowResult window) {
        var auditEvent = AuditEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType(EventType.CORRECTION_COMPUTED)
                .setSourceService("control-orchestrator")
                .setCorrelationId(correlationId)
                .setPayload(String.format(
                        "{\"correctionId\":\"%s\",\"magnitude\":%.4f,\"readingCount\":%d,\"avgFreq\":%.3f}",
                        correctionId, correction, window.readingCount(), window.averageFrequency()))
                .setTimestampMs(System.currentTimeMillis())
                .build();

        var auditRecord = new ProducerRecord<>(Topics.AUDIT_EVENTS, correlationId, auditEvent);
        CorrelationId.writeToHeaders(auditRecord.headers(), correlationId);
        auditTemplate.send(auditRecord);
    }
}
