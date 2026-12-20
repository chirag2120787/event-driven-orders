package io.github.chirag2120787.eventdriven.messaging.consumer;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Turns at-least-once delivery into effectively-once processing. The processed-message marker is
 * written in the same transaction as the handler's own changes: if the handler fails, the marker
 * rolls back with it and the redelivery is processed again.
 */
public class IdempotencyGuard {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyGuard.class);

    private final ProcessedMessageRepository repository;
    private final Clock clock;
    private final MeterRegistry meterRegistry;

    public IdempotencyGuard(ProcessedMessageRepository repository, Clock clock, MeterRegistry meterRegistry) {
        this.repository = repository;
        this.clock = clock;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Claims a message for processing.
     *
     * @return {@code true} if this consumer has not processed the message before, {@code false} for a
     *     duplicate that must be skipped
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean claim(String consumer, UUID messageId) {
        boolean firstDelivery = repository.insertIfAbsent(consumer, messageId, clock.instant()) == 1;
        if (!firstDelivery) {
            log.info("Skipping duplicate message {} for consumer {}", messageId, consumer);
            Counter.builder("messaging.messages.duplicate")
                    .description("Redelivered messages skipped by the idempotency guard")
                    .tag("consumer", consumer)
                    .register(meterRegistry)
                    .increment();
        }
        return firstDelivery;
    }
}
