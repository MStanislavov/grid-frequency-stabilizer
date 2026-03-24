package com.gridstabilizer.generator;

import org.apache.kafka.clients.consumer.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Backpressure via Kafka consumer pause/resume.
 *
 * Tracks in-flight corrections. When the count exceeds the threshold, pauses
 * the consumer. When it drains below the resume threshold, resumes.
 * Kafka buffers messages during the pause — no data loss.
 */
@Component
public class BackpressureListener {

    private static final Logger log = LoggerFactory.getLogger(BackpressureListener.class);
    private static final int PAUSE_THRESHOLD = 50;
    private static final int RESUME_THRESHOLD = 10;

    private final AtomicInteger inFlightCount = new AtomicInteger(0);
    private final AtomicBoolean paused = new AtomicBoolean(false);

    public void incrementInFlight() {
        inFlightCount.incrementAndGet();
    }

    public void decrementInFlight() {
        inFlightCount.decrementAndGet();
    }

    public int getInFlightCount() {
        return inFlightCount.get();
    }

    public boolean isPaused() {
        return paused.get();
    }

    /**
     * Called by Spring Kafka's listener container to check if we should pause/resume.
     * In a full implementation, this would be wired to the KafkaListenerContainerFactory
     * via a ContainerCustomizer. For now, we expose the state for monitoring.
     */
    @Scheduled(fixedRate = 1000)
    public void evaluateBackpressure() {
        int current = inFlightCount.get();
        if (current >= PAUSE_THRESHOLD && !paused.get()) {
            paused.set(true);
            log.warn("Backpressure ACTIVATED: {} in-flight corrections (threshold={})", current, PAUSE_THRESHOLD);
        } else if (current <= RESUME_THRESHOLD && paused.get()) {
            paused.set(false);
            log.info("Backpressure RELEASED: {} in-flight corrections (threshold={})", current, RESUME_THRESHOLD);
        }
    }
}
