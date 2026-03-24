package com.gridstabilizer.sensor;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WaveformGeneratorTest {

    private static final double NOMINAL = 50.0;
    private static final double NOISE_AMPLITUDE = 0.05;

    @Test
    void readingsStayWithinExpectedBounds() {
        var generator = new WaveformGenerator(NOMINAL, NOISE_AMPLITUDE);

        for (int i = 0; i < 10_000; i++) {
            double reading = generator.nextReading();
            // Drift clamped to ±0.5, noise is Gaussian with the given amplitude.
            // 4-sigma bound on noise gives a generous outer envelope.
            double maxDeviation = 0.5 + 4.0 * NOISE_AMPLITUDE;
            assertTrue(reading >= NOMINAL - maxDeviation && reading <= NOMINAL + maxDeviation,
                    "Reading %.6f out of bounds [%.2f, %.2f]".formatted(
                            reading, NOMINAL - maxDeviation, NOMINAL + maxDeviation));
        }
    }

    @Test
    void averageConvergesToNominalOverLargeSample() {
        var generator = new WaveformGenerator(NOMINAL, NOISE_AMPLITUDE);

        double sum = 0;
        int n = 50_000;
        for (int i = 0; i < n; i++) {
            sum += generator.nextReading();
        }
        double avg = sum / n;

        // Mean reversion should keep the average close to nominal
        assertEquals(NOMINAL, avg, 0.15,
                "Average %.4f should be close to nominal %.1f".formatted(avg, NOMINAL));
    }

    @RepeatedTest(5)
    void consecutiveReadingsAreNotConstant() {
        var generator = new WaveformGenerator(NOMINAL, NOISE_AMPLITUDE);
        double first = generator.nextReading();
        boolean foundDifferent = false;
        for (int i = 0; i < 100; i++) {
            if (Math.abs(generator.nextReading() - first) > 1e-12) {
                foundDifferent = true;
                break;
            }
        }
        assertTrue(foundDifferent, "Readings should vary between calls");
    }
}
