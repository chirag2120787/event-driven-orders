package io.github.chirag2120787.eventdriven.messaging.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface OutboxRepository extends JpaRepository<OutboxMessage, UUID> {

    /**
     * Locks the oldest unpublished messages. {@code SKIP LOCKED} lets several relay instances work
     * in parallel without blocking on, or double-publishing, each other's rows.
     */
    @Query(value = """
            SELECT * FROM outbox_messages
            WHERE published_at IS NULL
            ORDER BY created_at, id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxMessage> lockNextBatch(int limit);

    long countByPublishedAtIsNull();

    @Modifying
    @Query("DELETE FROM OutboxMessage m WHERE m.publishedAt < :cutoff")
    int deletePublishedBefore(Instant cutoff);
}
