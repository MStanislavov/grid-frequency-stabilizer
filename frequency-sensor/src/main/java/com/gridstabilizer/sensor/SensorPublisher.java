package com.gridstabilizer.sensor;

import com.gridstabilizer.messaging.CorrelationId;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.FrequencyReading;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class SensorPublisher {

    private static final Logger log = LoggerFactory.getLogger(SensorPublisher.class);
    private static final String SENSOR_ID = "sensor-01";

    private final KafkaTemplate<String, FrequencyReading> kafkaTemplate;
    private final WaveformGenerator waveformGenerator;

    public SensorPublisher(KafkaTemplate<String, FrequencyReading> kafkaTemplate,
                           SensorProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.waveformGenerator = new WaveformGenerator(
                properties.nominalFrequency(),
                properties.noiseAmplitude()
        );
    }

    @Scheduled(fixedDelayString = "${sensor.publish-interval-ms}")
    public void publishReading() {
        String readingId = UUID.randomUUID().toString();
        String correlationId = "reading-" + readingId;
        long now = System.currentTimeMillis();
        double frequency = waveformGenerator.nextReading();

        var reading = FrequencyReading.newBuilder()
                .setReadingId(readingId)
                .setSensorId(SENSOR_ID)
                .setFrequencyHz(frequency)
                .setTimestampMs(now)
                .setCorrelationId(correlationId)
                .build();

        var record = new ProducerRecord<>(Topics.FREQUENCY_READINGS, SENSOR_ID, reading);
        CorrelationId.writeToHeaders(record.headers(), correlationId);

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish reading {}: {}", readingId, ex.getMessage());
            } else {
                log.debug("Published reading {} freq={} Hz", readingId, frequency);
            }
        });
    }
}
