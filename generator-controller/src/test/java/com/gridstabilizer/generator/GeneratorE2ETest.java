package com.gridstabilizer.generator;

import com.gridstabilizer.idempotency.AppliedMessageRepository;
import com.gridstabilizer.messaging.Topics;
import com.gridstabilizer.messaging.avro.CorrectionCommand;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        classes = GeneratorControllerApplication.class,
        properties = {
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "spring.jpa.properties.hibernate.hbm2ddl.create_namespaces=true",
                "idempotency.retention-period=7d",
                "spring.kafka.consumer.auto-offset-reset=earliest"
        }
)
class GeneratorE2ETest {

    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withInitScript("init-test-schemas.sql");

    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @BeforeAll
    static void startContainers() {
        postgres.start();
        kafka.start();
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.properties.schema.registry.url", () -> "mock://test-e2e");
    }

    @Autowired
    GeneratorStateRepository stateRepository;

    @Autowired
    AppliedMessageRepository appliedMessageRepository;

    @BeforeEach
    void cleanup() {
        stateRepository.deleteAll();
        appliedMessageRepository.deleteAll();
    }

    // --- Helpers ---

    private KafkaProducer<String, CorrectionCommand> createAvroProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", "mock://test-e2e");
        return new KafkaProducer<>(props);
    }

    private CorrectionCommand correction(String id, double magnitude) {
        long now = System.currentTimeMillis();
        return CorrectionCommand.newBuilder()
                .setCorrectionId(id)
                .setWindowStart(now - 2000)
                .setWindowEnd(now)
                .setAverageFrequencyHz(49.8)
                .setDeviationHz(0.2)
                .setCorrectionMagnitude(magnitude)
                .setReadingCount(10)
                .setCorrelationId("window-" + id)
                .setTimestampMs(now)
                .build();
    }

    private void publishCorrection(String correctionId, double magnitude) {
        try (var producer = createAvroProducer()) {
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, correctionId, correction(correctionId, magnitude)));
            producer.flush();
        }
    }

    // --- Scenario 1: Happy path ---

    @Test
    void correctionIsAppliedToGeneratorState() {
        String id = "happy-" + UUID.randomUUID();
        publishCorrection(id, 0.3);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var state = stateRepository.findById("generator-01");
            assertTrue(state.isPresent(), "Generator state should exist");
            assertEquals(id, state.get().getLastCorrectionId());
            assertEquals(0.3, state.get().getCurrentOutput(), 1e-4);
            assertEquals(1, state.get().getTotalCorrectionsApplied());
        });

        assertTrue(appliedMessageRepository.existsById(id),
                "Correction ID should be recorded in idempotency store");
    }

    // --- Scenario 2: Multiple corrections accumulate ---

    @Test
    void multipleCorrectionsAccumulateInGeneratorState() {
        String id1 = "multi-1-" + UUID.randomUUID();
        String id2 = "multi-2-" + UUID.randomUUID();
        String id3 = "multi-3-" + UUID.randomUUID();

        try (var producer = createAvroProducer()) {
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id1, correction(id1, 0.1)));
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id2, correction(id2, 0.2)));
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id3, correction(id3, 0.3)));
            producer.flush();
        }

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var state = stateRepository.findById("generator-01");
            assertTrue(state.isPresent());
            assertEquals(3, state.get().getTotalCorrectionsApplied());
            assertEquals(0.6, state.get().getCurrentOutput(), 1e-4);
        });
    }

    // --- Scenario 3: Kill-generator equivalent — idempotency prevents double-apply ---

    @Test
    void duplicateCorrectionIsRejected() {
        String id = "dup-" + UUID.randomUUID();

        try (var producer = createAvroProducer()) {
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id, correction(id, 0.5)));
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id, correction(id, 0.5)));
            producer.flush();
        }

        // Wait for both messages to be consumed
        await().atMost(Duration.ofSeconds(15)).pollDelay(Duration.ofSeconds(3)).untilAsserted(() -> {
            var state = stateRepository.findById("generator-01");
            assertTrue(state.isPresent());
            assertEquals(1, state.get().getTotalCorrectionsApplied(),
                    "Duplicate correction should be rejected — only 1 application");
            assertEquals(0.5, state.get().getCurrentOutput(), 1e-4);
        });
    }

    // --- Scenario 4: Batch duplicate injection — 5 identical messages ---

    @Test
    void batchDuplicatesAreRejected() {
        String id = "batch-" + UUID.randomUUID();

        try (var producer = createAvroProducer()) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(Topics.CORRECTIONS, id, correction(id, 0.2)));
            }
            producer.flush();
        }

        await().atMost(Duration.ofSeconds(15)).pollDelay(Duration.ofSeconds(3)).untilAsserted(() -> {
            var state = stateRepository.findById("generator-01");
            assertTrue(state.isPresent());
            assertEquals(1, state.get().getTotalCorrectionsApplied(),
                    "Only 1 of 5 duplicates should be applied");
            assertEquals(0.2, state.get().getCurrentOutput(), 1e-4);
        });
    }

    // --- Scenario 5: Kafka broker outage — pipeline recovers ---

    @Test
    void pipelineRecoversAfterKafkaPause() throws Exception {
        // Apply a correction before the outage
        String id1 = "pre-outage-" + UUID.randomUUID();
        publishCorrection(id1, 0.1);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertTrue(appliedMessageRepository.existsById(id1)));

        // Simulate broker outage by pausing the Kafka container
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        Thread.sleep(5000);

        // Resume broker
        kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        Thread.sleep(3000); // Let broker stabilize

        // Send another correction after recovery
        String id2 = "post-outage-" + UUID.randomUUID();
        publishCorrection(id2, 0.2);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertTrue(appliedMessageRepository.existsById(id2),
                    "Correction sent after Kafka recovery should be applied");
        });
    }

    // --- Scenario 6: Poison message — routed to DLQ after retries ---

    @Test
    void poisonMessageRoutedToDlq() {
        // Send raw bytes that cannot be deserialized as Avro
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        try (var producer = new KafkaProducer<String, byte[]>(props)) {
            producer.send(new ProducerRecord<>(Topics.CORRECTIONS, "poison-key", "NOT_VALID_AVRO".getBytes()));
            producer.flush();
        }

        // Consume from the DLQ topic and verify the poison message arrived
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-test-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArrayDeserializer.class.getName());

        await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            try (var consumer = new KafkaConsumer<String, byte[]>(consumerProps)) {
                consumer.subscribe(List.of(Topics.CORRECTIONS + ".dlq"));
                var records = consumer.poll(Duration.ofSeconds(3));
                assertFalse(records.isEmpty(), "Poison message should appear in corrections.dlq");
            }
        });
    }
}
