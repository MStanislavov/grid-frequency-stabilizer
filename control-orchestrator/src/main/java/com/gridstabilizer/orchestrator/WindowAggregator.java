package com.gridstabilizer.orchestrator;

import com.gridstabilizer.messaging.avro.FrequencyReading;

import java.util.ArrayList;
import java.util.List;

public class WindowAggregator {

    private final long windowDurationMs;

    private long currentWindowStart;
    private final List<FrequencyReading> currentReadings = new ArrayList<>();

    public WindowAggregator(long windowDurationMs) {
        this.windowDurationMs = windowDurationMs;
        this.currentWindowStart = alignToWindow(System.currentTimeMillis());
    }

    public record WindowResult(
            long windowStart,
            long windowEnd,
            double averageFrequency,
            int readingCount,
            List<String> correlationIds
    ) {}

    public synchronized WindowResult addReading(FrequencyReading reading) {
        long readingWindow = alignToWindow(reading.getTimestampMs());

        // If this reading belongs to a new window, flush the current one
        if (readingWindow > currentWindowStart && !currentReadings.isEmpty()) {
            WindowResult result = flushWindow();
            currentWindowStart = readingWindow;
            currentReadings.clear();
            currentReadings.add(reading);
            return result;
        }

        // Same window or first reading in a new window
        if (readingWindow > currentWindowStart) {
            currentWindowStart = readingWindow;
        }
        currentReadings.add(reading);
        return null; // Window not yet complete
    }

    public synchronized WindowResult forceFlush() {
        if (currentReadings.isEmpty()) {
            return null;
        }
        WindowResult result = flushWindow();
        currentWindowStart = alignToWindow(System.currentTimeMillis());
        currentReadings.clear();
        return result;
    }

    private WindowResult flushWindow() {
        double avgFreq = currentReadings.stream()
                .mapToDouble(FrequencyReading::getFrequencyHz)
                .average()
                .orElse(0.0);

        List<String> correlationIds = currentReadings.stream()
                .map(FrequencyReading::getCorrelationId)
                .toList();

        return new WindowResult(
                currentWindowStart,
                currentWindowStart + windowDurationMs,
                avgFreq,
                currentReadings.size(),
                correlationIds
        );
    }

    private long alignToWindow(long timestampMs) {
        return (timestampMs / windowDurationMs) * windowDurationMs;
    }
}
