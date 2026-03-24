package com.gridstabilizer.generator;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class GeneratorStateTest {

    @Test
    void newStateHasZeroOutput() {
        var state = new GeneratorState("gen-01");
        assertEquals(0.0, state.getCurrentOutput(), 1e-9);
        assertEquals(0, state.getTotalCorrectionsApplied());
        assertNull(state.getLastCorrectionId());
    }

    @Test
    void applyCorrectionUpdatesOutput() {
        var state = new GeneratorState("gen-01");
        state.applyCorrection("corr-1", 0.75);

        assertEquals(0.75, state.getCurrentOutput(), 1e-9);
        assertEquals("corr-1", state.getLastCorrectionId());
        assertEquals(0.75, state.getLastCorrectionMagnitude(), 1e-9);
        assertEquals(1, state.getTotalCorrectionsApplied());
        assertNotNull(state.getUpdatedAt());
    }

    @Test
    void multipleCorrectionsAccumulate() {
        var state = new GeneratorState("gen-01");
        state.applyCorrection("corr-1", 0.5);
        state.applyCorrection("corr-2", -0.2);
        state.applyCorrection("corr-3", 0.3);

        assertEquals(0.6, state.getCurrentOutput(), 1e-9);
        assertEquals(3, state.getTotalCorrectionsApplied());
        assertEquals("corr-3", state.getLastCorrectionId());
    }

    @Test
    void negativeCorrectionReducesOutput() {
        var state = new GeneratorState("gen-01");
        state.applyCorrection("corr-1", -1.5);

        assertEquals(-1.5, state.getCurrentOutput(), 1e-9);
    }
}
