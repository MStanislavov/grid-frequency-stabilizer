package com.gridstabilizer.idempotency;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = IdempotencyStoreIntegrationTest.TestApplication.class,
        properties = {
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "idempotency.retention-period=1s"
        })
class IdempotencyStoreIntegrationTest {

    @SpringBootApplication
    @EnableConfigurationProperties(IdempotencyProperties.class)
    static class TestApplication {}

    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @BeforeAll
    static void startContainers() {
        postgres.start();
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    IdempotencyStore idempotencyStore;

    @Autowired
    AppliedMessageRepository repository;

    @BeforeEach
    void cleanUp() {
        repository.deleteAll();
    }

    @Test
    void newMessageReturnsTrueAndIsRecorded() {
        assertTrue(idempotencyStore.checkAndRecord("msg-001"));
        assertTrue(repository.existsById("msg-001"));
    }

    @Test
    void duplicateMessageReturnsFalse() {
        assertTrue(idempotencyStore.checkAndRecord("msg-002"));
        assertFalse(idempotencyStore.checkAndRecord("msg-002"));
    }

    @Test
    void distinctMessagesAreAllRecorded() {
        assertTrue(idempotencyStore.checkAndRecord("msg-a"));
        assertTrue(idempotencyStore.checkAndRecord("msg-b"));
        assertTrue(idempotencyStore.checkAndRecord("msg-c"));
        assertEquals(3, repository.count());
    }

    @Test
    void cleanupRemovesExpiredEntries() throws InterruptedException {
        idempotencyStore.checkAndRecord("old-msg");

        // Retention is 1 second in test properties — wait for expiry
        Thread.sleep(1500);

        idempotencyStore.cleanupExpiredEntries();
        assertFalse(repository.existsById("old-msg"), "Expired entry should be removed");
    }

    @Test
    void cleanupPreservesRecentEntries() throws InterruptedException {
        idempotencyStore.checkAndRecord("old-msg");
        Thread.sleep(1500);

        // Record a fresh message after the sleep
        idempotencyStore.checkAndRecord("new-msg");

        idempotencyStore.cleanupExpiredEntries();
        assertFalse(repository.existsById("old-msg"), "Expired entry should be removed");
        assertTrue(repository.existsById("new-msg"), "Recent entry should be preserved");
    }
}
