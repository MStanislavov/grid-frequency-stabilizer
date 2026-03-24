package com.gridstabilizer.orchestrator;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "correction_decisions", schema = "orchestrator")
public class CorrectionDecision {

    @Id
    @Column(name = "correction_id")
    private String correctionId;

    @Column(name = "window_start", nullable = false)
    private long windowStart;

    @Column(name = "window_end", nullable = false)
    private long windowEnd;

    @Column(name = "average_frequency_hz", nullable = false)
    private double averageFrequencyHz;

    @Column(name = "deviation_hz", nullable = false)
    private double deviationHz;

    @Column(name = "correction_magnitude", nullable = false)
    private double correctionMagnitude;

    @Column(name = "reading_count", nullable = false)
    private int readingCount;

    @Column(name = "correlation_id", nullable = false)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected CorrectionDecision() {}

    public CorrectionDecision(String correctionId, long windowStart, long windowEnd,
                              double averageFrequencyHz, double deviationHz,
                              double correctionMagnitude, int readingCount,
                              String correlationId) {
        this.correctionId = correctionId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.averageFrequencyHz = averageFrequencyHz;
        this.deviationHz = deviationHz;
        this.correctionMagnitude = correctionMagnitude;
        this.readingCount = readingCount;
        this.correlationId = correlationId;
        this.createdAt = Instant.now();
    }

    public String getCorrectionId() { return correctionId; }
    public long getWindowStart() { return windowStart; }
    public long getWindowEnd() { return windowEnd; }
    public double getAverageFrequencyHz() { return averageFrequencyHz; }
    public double getDeviationHz() { return deviationHz; }
    public double getCorrectionMagnitude() { return correctionMagnitude; }
    public int getReadingCount() { return readingCount; }
    public String getCorrelationId() { return correlationId; }
    public Instant getCreatedAt() { return createdAt; }
}
