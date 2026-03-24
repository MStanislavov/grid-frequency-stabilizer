package com.gridstabilizer.messaging;

import com.gridstabilizer.messaging.avro.AuditEvent;
import com.gridstabilizer.messaging.avro.CorrectionCommand;
import com.gridstabilizer.messaging.avro.EventType;
import com.gridstabilizer.messaging.avro.FrequencyReading;
import org.apache.avro.io.*;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class AvroSchemaContractTest {

    @Test
    void frequencyReadingRoundTrip() throws IOException {
        var original = FrequencyReading.newBuilder()
                .setReadingId("read-001")
                .setSensorId("sensor-01")
                .setFrequencyHz(49.95)
                .setTimestampMs(1700000000000L)
                .setCorrelationId("corr-001")
                .build();

        var deserialized = roundTrip(original, FrequencyReading.class);

        assertEquals(original.getReadingId(), deserialized.getReadingId());
        assertEquals(original.getSensorId(), deserialized.getSensorId());
        assertEquals(original.getFrequencyHz(), deserialized.getFrequencyHz(), 1e-9);
        assertEquals(original.getTimestampMs(), deserialized.getTimestampMs());
        assertEquals(original.getCorrelationId(), deserialized.getCorrelationId());
    }

    @Test
    void correctionCommandRoundTrip() throws IOException {
        var original = CorrectionCommand.newBuilder()
                .setCorrectionId("corr-100")
                .setWindowStart(1700000000000L)
                .setWindowEnd(1700000002000L)
                .setAverageFrequencyHz(49.8)
                .setDeviationHz(0.2)
                .setCorrectionMagnitude(0.3)
                .setReadingCount(13)
                .setCorrelationId("window-100")
                .setTimestampMs(1700000002000L)
                .build();

        var deserialized = roundTrip(original, CorrectionCommand.class);

        assertEquals(original.getCorrectionId(), deserialized.getCorrectionId());
        assertEquals(original.getWindowStart(), deserialized.getWindowStart());
        assertEquals(original.getWindowEnd(), deserialized.getWindowEnd());
        assertEquals(original.getAverageFrequencyHz(), deserialized.getAverageFrequencyHz(), 1e-9);
        assertEquals(original.getDeviationHz(), deserialized.getDeviationHz(), 1e-9);
        assertEquals(original.getCorrectionMagnitude(), deserialized.getCorrectionMagnitude(), 1e-9);
        assertEquals(original.getReadingCount(), deserialized.getReadingCount());
        assertEquals(original.getCorrelationId(), deserialized.getCorrelationId());
        assertEquals(original.getTimestampMs(), deserialized.getTimestampMs());
    }

    @Test
    void auditEventRoundTrip() throws IOException {
        var original = AuditEvent.newBuilder()
                .setEventId("evt-001")
                .setEventType(EventType.CORRECTION_APPLIED)
                .setSourceService("generator-controller")
                .setCorrelationId("corr-001")
                .setPayload("{\"correctionId\":\"corr-100\",\"magnitude\":0.3}")
                .setTimestampMs(1700000003000L)
                .build();

        var deserialized = roundTrip(original, AuditEvent.class);

        assertEquals(original.getEventId(), deserialized.getEventId());
        assertEquals(original.getEventType(), deserialized.getEventType());
        assertEquals(original.getSourceService(), deserialized.getSourceService());
        assertEquals(original.getCorrelationId(), deserialized.getCorrelationId());
        assertEquals(original.getPayload(), deserialized.getPayload());
        assertEquals(original.getTimestampMs(), deserialized.getTimestampMs());
    }

    @Test
    void allAuditEventTypesAreValid() {
        for (EventType type : EventType.values()) {
            var event = AuditEvent.newBuilder()
                    .setEventId("evt-" + type.name())
                    .setEventType(type)
                    .setSourceService("test")
                    .setCorrelationId("corr-test")
                    .setPayload("{}")
                    .setTimestampMs(System.currentTimeMillis())
                    .build();
            assertEquals(type, event.getEventType());
        }
    }

    @Test
    void schemasAreParseableAndHaveExpectedFields() {
        var readingSchema = FrequencyReading.getClassSchema();
        assertNotNull(readingSchema.getField("readingId"));
        assertNotNull(readingSchema.getField("frequencyHz"));
        assertNotNull(readingSchema.getField("timestampMs"));

        var commandSchema = CorrectionCommand.getClassSchema();
        assertNotNull(commandSchema.getField("correctionId"));
        assertNotNull(commandSchema.getField("correctionMagnitude"));
        assertNotNull(commandSchema.getField("readingCount"));

        var auditSchema = AuditEvent.getClassSchema();
        assertNotNull(auditSchema.getField("eventId"));
        assertNotNull(auditSchema.getField("eventType"));
        assertNotNull(auditSchema.getField("payload"));
    }

    private <T extends org.apache.avro.specific.SpecificRecordBase> T roundTrip(
            T original, Class<T> clazz) throws IOException {
        // Serialize
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DatumWriter<T> writer = new SpecificDatumWriter<>(clazz);
        Encoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        writer.write(original, encoder);
        encoder.flush();

        // Deserialize
        DatumReader<T> reader = new SpecificDatumReader<>(clazz);
        Decoder decoder = DecoderFactory.get().binaryDecoder(out.toByteArray(), null);
        return reader.read(null, decoder);
    }
}
