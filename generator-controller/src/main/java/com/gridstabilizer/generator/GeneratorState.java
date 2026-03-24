package com.gridstabilizer.generator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "generator_state", schema = "generator")
public class GeneratorState {

    @Id
    @Column(name = "generator_id")
    private String generatorId;

    @Column(name = "current_output", nullable = false)
    private double currentOutput;

    @Column(name = "last_correction_id")
    private String lastCorrectionId;

    @Column(name = "last_correction_magnitude")
    private double lastCorrectionMagnitude;

    @Column(name = "total_corrections_applied", nullable = false)
    private long totalCorrectionsApplied;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected GeneratorState() {}

    public GeneratorState(String generatorId) {
        this.generatorId = generatorId;
        this.currentOutput = 0.0;
        this.totalCorrectionsApplied = 0;
        this.updatedAt = Instant.now();
    }

    public void applyCorrection(String correctionId, double magnitude) {
        this.currentOutput += magnitude;
        this.lastCorrectionId = correctionId;
        this.lastCorrectionMagnitude = magnitude;
        this.totalCorrectionsApplied++;
        this.updatedAt = Instant.now();
    }

    public String getGeneratorId() { return generatorId; }
    public double getCurrentOutput() { return currentOutput; }
    public String getLastCorrectionId() { return lastCorrectionId; }
    public double getLastCorrectionMagnitude() { return lastCorrectionMagnitude; }
    public long getTotalCorrectionsApplied() { return totalCorrectionsApplied; }
    public Instant getUpdatedAt() { return updatedAt; }
}
