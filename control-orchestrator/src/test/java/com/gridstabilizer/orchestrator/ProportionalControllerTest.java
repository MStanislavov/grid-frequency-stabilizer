package com.gridstabilizer.orchestrator;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ProportionalControllerTest {

    private static final double NOMINAL = 50.0;
    private static final double GAIN = 1.5;

    private final ProportionalController controller = new ProportionalController(GAIN, NOMINAL);

    @Test
    void correctionIsZeroWhenFrequencyEqualsNominal() {
        assertEquals(0.0, controller.computeCorrection(50.0), 1e-9);
    }

    @Test
    void positiveCorrectionWhenFrequencyBelowNominal() {
        double correction = controller.computeCorrection(49.8);
        assertTrue(correction > 0, "Correction should be positive when frequency is below nominal");
        assertEquals(GAIN * 0.2, correction, 1e-9);
    }

    @Test
    void negativeCorrectionWhenFrequencyAboveNominal() {
        double correction = controller.computeCorrection(50.3);
        assertTrue(correction < 0, "Correction should be negative when frequency is above nominal");
        assertEquals(GAIN * -0.3, correction, 1e-9);
    }

    @Test
    void correctionScalesLinearlyWithGain() {
        var lowGain = new ProportionalController(1.0, NOMINAL);
        var highGain = new ProportionalController(3.0, NOMINAL);

        double freq = 49.5;
        assertEquals(lowGain.computeCorrection(freq) * 3.0, highGain.computeCorrection(freq), 1e-9);
    }

    @Test
    void deviationIsNominalMinusAverage() {
        assertEquals(0.2, controller.getDeviation(49.8), 1e-9);
        assertEquals(-0.3, controller.getDeviation(50.3), 1e-9);
        assertEquals(0.0, controller.getDeviation(50.0), 1e-9);
    }
}
