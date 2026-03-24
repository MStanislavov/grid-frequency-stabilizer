package com.gridstabilizer.orchestrator;

import com.gridstabilizer.messaging.avro.FrequencyReading;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WindowAggregatorTest {

    private static final long WINDOW_MS = 2000;

    /** Aligns a timestamp down to the start of its window, matching WindowAggregator's logic. */
    private static long alignToWindow(long timestampMs) {
        return (timestampMs / WINDOW_MS) * WINDOW_MS;
    }

    private FrequencyReading reading(double freqHz, long timestampMs, String correlationId) {
        return FrequencyReading.newBuilder()
                .setReadingId("r-" + timestampMs)
                .setSensorId("sensor-01")
                .setFrequencyHz(freqHz)
                .setTimestampMs(timestampMs)
                .setCorrelationId(correlationId)
                .build();
    }

    @Test
    void singleReadingReturnsNull() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long windowStart = alignToWindow(now);
        // Reading within the current window
        assertNull(agg.addReading(reading(50.0, windowStart + 100, "c1")));
    }

    @Test
    void readingInNewWindowFlushesCurrentWindow() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long windowStart = alignToWindow(now);

        // Two readings in the current window
        agg.addReading(reading(49.8, windowStart + 100, "c1"));
        agg.addReading(reading(50.2, windowStart + 500, "c2"));

        // This reading is in the NEXT window — triggers flush of previous window
        var result = agg.addReading(reading(50.0, windowStart + WINDOW_MS + 100, "c3"));
        assertNotNull(result, "Should flush window when crossing boundary");

        assertEquals(windowStart, result.windowStart());
        assertEquals(windowStart + WINDOW_MS, result.windowEnd());
        assertEquals(50.0, result.averageFrequency(), 1e-9);
        assertEquals(2, result.readingCount());
        assertEquals(2, result.correlationIds().size());
        assertTrue(result.correlationIds().contains("c1"));
        assertTrue(result.correlationIds().contains("c2"));
    }

    @Test
    void forceFlushReturnsResultWhenReadingsExist() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long windowStart = alignToWindow(now);

        agg.addReading(reading(49.9, windowStart + 100, "c1"));
        agg.addReading(reading(50.1, windowStart + 200, "c2"));

        var result = agg.forceFlush();
        assertNotNull(result);
        assertEquals(2, result.readingCount());
        assertEquals(50.0, result.averageFrequency(), 1e-9);
    }

    @Test
    void forceFlushReturnsNullWhenEmpty() {
        var agg = new WindowAggregator(WINDOW_MS);
        assertNull(agg.forceFlush());
    }

    @Test
    void averageFrequencyCalculatedCorrectly() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long windowStart = alignToWindow(now);

        agg.addReading(reading(49.0, windowStart + 100, "c1"));
        agg.addReading(reading(50.0, windowStart + 200, "c2"));
        agg.addReading(reading(51.0, windowStart + 300, "c3"));

        var result = agg.forceFlush();
        assertNotNull(result);
        assertEquals(50.0, result.averageFrequency(), 1e-9);
    }

    @Test
    void windowAlignsToBoundaries() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long windowStart = alignToWindow(now);

        // Readings in the current window
        agg.addReading(reading(50.0, windowStart + 500, "c1"));
        agg.addReading(reading(50.0, windowStart + 900, "c2"));

        // Reading in next window → triggers flush
        var result = agg.addReading(reading(50.0, windowStart + WINDOW_MS + 100, "c3"));
        assertNotNull(result);
        assertEquals(windowStart, result.windowStart());
        assertEquals(windowStart + WINDOW_MS, result.windowEnd());
    }

    @Test
    void multipleWindowTransitions() {
        var agg = new WindowAggregator(WINDOW_MS);
        long now = System.currentTimeMillis();
        long w1 = alignToWindow(now);
        long w2 = w1 + WINDOW_MS;
        long w3 = w2 + WINDOW_MS;

        // Window 1
        agg.addReading(reading(49.5, w1 + 100, "c1"));
        var r1 = agg.addReading(reading(50.0, w2 + 100, "c2"));
        assertNotNull(r1);
        assertEquals(1, r1.readingCount());
        assertEquals(49.5, r1.averageFrequency(), 1e-9);

        // Window 2
        var r2 = agg.addReading(reading(50.5, w3 + 100, "c3"));
        assertNotNull(r2);
        assertEquals(1, r2.readingCount());
        assertEquals(50.0, r2.averageFrequency(), 1e-9);
    }
}
