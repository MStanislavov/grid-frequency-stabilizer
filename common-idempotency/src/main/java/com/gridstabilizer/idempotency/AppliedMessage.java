package com.gridstabilizer.idempotency;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "applied_messages")
public class AppliedMessage {

    @Id
    @Column(name = "message_id")
    private String messageId;

    @Column(name = "applied_at", nullable = false)
    private Instant appliedAt;

    protected AppliedMessage() {}

    public AppliedMessage(String messageId) {
        this.messageId = messageId;
        this.appliedAt = Instant.now();
    }

    public String getMessageId() { return messageId; }
    public Instant getAppliedAt() { return appliedAt; }
}
