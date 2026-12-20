package io.github.chirag2120787.eventdriven.messaging.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Tuning knobs of the outbox relay. The polling and clean-up intervals are read directly by the
 * {@code @Scheduled} methods as {@code outbox.poll-interval} and {@code outbox.cleanup-interval}.
 *
 * @param batchSize   maximum number of messages locked and sent per relay transaction
 * @param sendTimeout how long the relay waits for the broker to acknowledge a message
 * @param retention   how long published messages are kept for troubleshooting before deletion
 */
@ConfigurationProperties("outbox")
public record OutboxProperties(
        @DefaultValue("100") int batchSize,
        @DefaultValue("10s") Duration sendTimeout,
        @DefaultValue("7d") Duration retention) {
}
