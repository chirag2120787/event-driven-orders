package io.github.chirag2120787.eventdriven.messaging.consumer;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface ProcessedMessageRepository extends JpaRepository<ProcessedMessage, ProcessedMessage.Key> {

    /**
     * Inserts the marker unless it already exists and returns the number of inserted rows.
     * A concurrent insert of the same key blocks on the primary key until the other transaction
     * finishes, so exactly one of two parallel deliveries gets {@code 1}.
     */
    @Modifying
    @Query(value = """
            INSERT INTO processed_messages (consumer, message_id, processed_at)
            VALUES (:consumer, :messageId, :processedAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(String consumer, UUID messageId, Instant processedAt);
}
