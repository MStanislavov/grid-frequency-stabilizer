package com.gridstabilizer.idempotency;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "idempotency")
public record IdempotencyProperties(
        Duration retentionPeriod
) {
    public IdempotencyProperties {
        if (retentionPeriod == null) {
            retentionPeriod = Duration.ofDays(7); // Default: align with Kafka retention
        }
    }
}
