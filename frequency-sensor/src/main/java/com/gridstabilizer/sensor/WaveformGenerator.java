package com.gridstabilizer.sensor;

import java.util.concurrent.ThreadLocalRandom;

public class WaveformGenerator {

    private final double nominalFrequency;
    private final double noiseAmplitude;

    private double driftOffset = 0.0;
    private double driftVelocity = 0.0;

    public WaveformGenerator(double nominalFrequency, double noiseAmplitude) {
        this.nominalFrequency = nominalFrequency;
        this.noiseAmplitude = noiseAmplitude;
    }

    public double nextReading() {
        updateDrift();
        double noise = ThreadLocalRandom.current().nextGaussian() * noiseAmplitude;
        return nominalFrequency + driftOffset + noise;
    }

    private void updateDrift() {
        // Random walk with mean reversion — simulates slow grid frequency drift
        // that occasionally deviates from nominal before correcting back
        double meanReversionStrength = 0.02;
        double driftVolatility = 0.005;

        driftVelocity += -meanReversionStrength * driftOffset
                + driftVolatility * ThreadLocalRandom.current().nextGaussian();
        driftVelocity *= 0.95; // damping
        driftOffset += driftVelocity;

        // Clamp to realistic range (±0.5 Hz from nominal)
        driftOffset = Math.max(-0.5, Math.min(0.5, driftOffset));
    }
}
