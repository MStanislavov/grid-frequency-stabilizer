package com.gridstabilizer.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Custom Micrometer metrics for monitoring the grid stabilizer pipeline.
 */
@Component
public class GridMetrics {

    private final Counter correctionsApplied;
    private final Counter duplicatesRejected;
    private final Counter dlqRouted;
    private final Counter dlqReplayed;
    private final Counter retriesAttempted;

    public GridMetrics(MeterRegistry registry) {
        this.correctionsApplied = Counter.builder("gfs.corrections.applied")
                .description("Total corrections successfully applied to generator")
                .register(registry);

        this.duplicatesRejected = Counter.builder("gfs.corrections.duplicates")
                .description("Total duplicate corrections rejected by idempotency check")
                .register(registry);

        this.dlqRouted = Counter.builder("gfs.dlq.routed")
                .description("Total messages routed to DLQ after retry exhaustion")
                .register(registry);

        this.dlqReplayed = Counter.builder("gfs.dlq.replayed")
                .description("Total messages replayed from DLQ")
                .register(registry);

        this.retriesAttempted = Counter.builder("gfs.retries.attempted")
                .description("Total retry attempts across all consumers")
                .register(registry);
    }

    public void recordCorrectionApplied() { correctionsApplied.increment(); }
    public void recordDuplicateRejected() { duplicatesRejected.increment(); }
    public void recordDlqRouted() { dlqRouted.increment(); }
    public void recordDlqReplayed() { dlqReplayed.increment(); }
    public void recordRetryAttempted() { retriesAttempted.increment(); }
}
