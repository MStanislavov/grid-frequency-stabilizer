package com.gridstabilizer.orchestrator;

public class ProportionalController {

    private final double proportionalGain;
    private final double nominalFrequency;

    public ProportionalController(double proportionalGain, double nominalFrequency) {
        this.proportionalGain = proportionalGain;
        this.nominalFrequency = nominalFrequency;
    }

    public double computeCorrection(double averageFrequency) {
        double deviation = nominalFrequency - averageFrequency;
        return proportionalGain * deviation;
    }

    public double getDeviation(double averageFrequency) {
        return nominalFrequency - averageFrequency;
    }
}
