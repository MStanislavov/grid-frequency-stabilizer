package com.gridstabilizer.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic frequencyReadingsTopic() {
        return TopicBuilder.name(Topics.FREQUENCY_READINGS)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic correctionsTopic() {
        return TopicBuilder.name(Topics.CORRECTIONS)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic auditEventsTopic() {
        return TopicBuilder.name(Topics.AUDIT_EVENTS)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
