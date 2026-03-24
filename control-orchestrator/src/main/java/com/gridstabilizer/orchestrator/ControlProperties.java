package com.gridstabilizer.orchestrator;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "control")
public record ControlProperties(
        long windowDurationMs,
        double proportionalGain,
        double nominalFrequency
) {
    public ControlProperties {
        if (windowDurationMs <= 0) throw new IllegalArgumentException("windowDurationMs must be positive");
        if (proportionalGain <= 0) throw new IllegalArgumentException("proportionalGain must be positive");
        if (nominalFrequency <= 0) throw new IllegalArgumentException("nominalFrequency must be positive");
    }
}
