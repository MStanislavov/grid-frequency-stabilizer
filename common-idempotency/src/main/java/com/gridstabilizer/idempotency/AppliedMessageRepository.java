package com.gridstabilizer.idempotency;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

import java.time.Instant;

public interface AppliedMessageRepository extends JpaRepository<AppliedMessage, String> {

    @Modifying
    @Query("DELETE FROM AppliedMessage m WHERE m.appliedAt < :cutoff")
    int deleteByAppliedAtBefore(Instant cutoff);
}
