package com.gridstabilizer.sensor;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "sensor")
public record SensorProperties(
        double nominalFrequency,
        long publishIntervalMs,
        double noiseAmplitude
) {
    public SensorProperties {
        if (nominalFrequency <= 0) throw new IllegalArgumentException("nominalFrequency must be positive");
        if (publishIntervalMs <= 0) throw new IllegalArgumentException("publishIntervalMs must be positive");
        if (noiseAmplitude < 0) throw new IllegalArgumentException("noiseAmplitude must be non-negative");
    }
}
