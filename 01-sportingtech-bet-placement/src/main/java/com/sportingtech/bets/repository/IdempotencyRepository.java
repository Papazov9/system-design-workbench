package com.sportingtech.bets.repository;

import com.sportingtech.bets.domain.IdempotencyRecord;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;

public interface IdempotencyRepository extends JpaRepository<IdempotencyRecord, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT i FROM IdempotencyRecord i WHERE i.key = :key")
    Optional<IdempotencyRecord> lockByKey(@Param("key") String key);

    @Modifying
    @Query("""
        UPDATE IdempotencyRecord i
           SET i.status        = com.sportingtech.bets.domain.IdempotencyRecord$Status.COMPLETED,
               i.responseBody  = :body,
               i.responseCode  = :code,
               i.completedAt   = :ts
         WHERE i.key = :key
        """)
    int markCompleted(@Param("key") String key,
                      @Param("body") String body,
                      @Param("code") int code,
                      @Param("ts") Instant ts);
}
