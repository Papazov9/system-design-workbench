package com.sportingtech.bets.repository;

import com.sportingtech.bets.infra.outbox.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * SELECT … FOR UPDATE SKIP LOCKED so multiple publisher instances
     * never race on the same row (foundations §2).
     */
    @Query(value = """
            SELECT * FROM outbox_event
             WHERE published_at IS NULL
             ORDER BY id
             LIMIT :n
             FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockUnpublished(@Param("n") int n);
}
