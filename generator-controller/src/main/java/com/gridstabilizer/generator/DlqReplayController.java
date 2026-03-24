package com.gridstabilizer.generator;

import com.gridstabilizer.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.util.*;

@RestController
@RequestMapping("/admin/dlq")
public class DlqReplayController {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayController.class);
    private static final String DLQ_TOPIC = Topics.CORRECTIONS + ".dlq";

    private final KafkaTemplate<Object, Object> kafkaTemplate;
    private final String bootstrapServers;
    private final String schemaRegistryUrl;

    public DlqReplayController(KafkaTemplate<Object, Object> kafkaTemplate,
                                @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                @Value("${spring.kafka.properties.schema.registry.url}") String schemaRegistryUrl) {
        this.kafkaTemplate = kafkaTemplate;
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @PostMapping("/replay")
    public ResponseEntity<Map<String, Object>> replayAll() {
        int replayed = 0;
        try (var consumer = createDlqConsumer()) {
            consumer.subscribe(List.of(DLQ_TOPIC));
            ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(5));
            for (var record : records) {
                var replayRecord = new ProducerRecord<>(Topics.CORRECTIONS, record.key(), record.value());
                for (Header header : record.headers()) {
                    replayRecord.headers().add(header);
                }
                kafkaTemplate.send(replayRecord);
                replayed++;
            }
            consumer.commitSync();
        }
        log.info("Replayed {} messages from DLQ", replayed);
        return ResponseEntity.ok(Map.of("replayed", replayed, "source", DLQ_TOPIC));
    }

    @PostMapping("/replay/{messageKey}")
    public ResponseEntity<Map<String, Object>> replayByKey(@PathVariable String messageKey) {
        int replayed = 0;
        try (var consumer = createDlqConsumer()) {
            consumer.subscribe(List.of(DLQ_TOPIC));
            ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(5));
            for (var record : records) {
                if (messageKey.equals(Objects.toString(record.key(), ""))) {
                    var replayRecord = new ProducerRecord<>(Topics.CORRECTIONS, record.key(), record.value());
                    for (Header header : record.headers()) {
                        replayRecord.headers().add(header);
                    }
                    kafkaTemplate.send(replayRecord);
                    replayed++;
                }
            }
            consumer.commitSync();
        }
        log.info("Replayed {} messages for key={} from DLQ", replayed, messageKey);
        return ResponseEntity.ok(Map.of("replayed", replayed, "messageKey", messageKey));
    }

    private KafkaConsumer<Object, Object> createDlqConsumer() {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-replay-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        props.put("schema.registry.url", schemaRegistryUrl);
        return new KafkaConsumer<>(props);
    }
}
