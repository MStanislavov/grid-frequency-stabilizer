package com.gridstabilizer.idempotency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class IdempotencyStore {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyStore.class);

    private final AppliedMessageRepository repository;
    private final IdempotencyProperties properties;

    public IdempotencyStore(AppliedMessageRepository repository, IdempotencyProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    /**
     * Atomically checks if a message has been processed and records it if not.
     *
     * @param messageId the unique message/correction ID
     * @return true if the message is new and was recorded; false if it's a duplicate
     */
    @Transactional
    public boolean checkAndRecord(String messageId) {
        if (repository.existsById(messageId)) {
            log.info("Duplicate message detected: {}", messageId);
            return false;
        }
        repository.save(new AppliedMessage(messageId));
        return true;
    }

    /**
     * Cleanup job: removes applied message records older than the configured retention period.
     * Runs every hour. Retention aligns with Kafka topic retention so that any message
     * that could be replayed from Kafka will still have its ID in the store.
     */
    @Scheduled(fixedRate = 3600000) // every hour
    @Transactional
    public void cleanupExpiredEntries() {
        Instant cutoff = Instant.now().minus(properties.retentionPeriod());
        int deleted = repository.deleteByAppliedAtBefore(cutoff);
        if (deleted > 0) {
            log.info("Idempotency cleanup: removed {} entries older than {}", deleted, cutoff);
        }
    }
}
