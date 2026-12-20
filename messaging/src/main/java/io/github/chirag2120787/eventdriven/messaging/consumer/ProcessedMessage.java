package io.github.chirag2120787.eventdriven.messaging.consumer;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;

/** Remembers that a consumer has already handled a message id. */
@Entity
@Table(name = "processed_messages")
public class ProcessedMessage {

    @EmbeddedId
    private Key key;

    @Column(nullable = false)
    private Instant processedAt;

    protected ProcessedMessage() {
        // for JPA
    }

    public Key getKey() {
        return key;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    /** Scoped per consumer so several consumers in one service can each process the same message. */
    @Embeddable
    public record Key(String consumer, UUID messageId) implements Serializable {
    }
}
