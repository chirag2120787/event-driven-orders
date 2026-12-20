package io.github.chirag2120787.eventdriven.messaging.consumer;

import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Builds the listener error handler: retry with exponential back-off in place (which preserves
 * per-partition ordering), then publish the record to {@code <topic>.DLT} and move on.
 */
public final class DeadLetterErrorHandlerFactory {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterErrorHandlerFactory.class);

    private DeadLetterErrorHandlerFactory() {
    }

    public static DefaultErrorHandler create(
            KafkaOperations<?, ?> kafkaOperations, ConsumerRetryProperties retry, MeterRegistry meterRegistry) {
        // Partition -1 lets the producer pick the DLT partition from the key, so the DLT may have
        // fewer partitions than the source topic.
        DeadLetterPublishingRecoverer publisher = new DeadLetterPublishingRecoverer(kafkaOperations,
                (record, exception) -> new TopicPartition(Topics.deadLetterTopicOf(record.topic()), -1));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
        backOff.setInitialInterval(retry.initialInterval().toMillis());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());

        DefaultErrorHandler handler = new DefaultErrorHandler((record, exception) -> {
            log.error("Dead-lettering {}-{}@{} after failure", record.topic(), record.partition(), record.offset(),
                    exception);
            Counter.builder("messaging.messages.dead-lettered")
                    .description("Records sent to a dead-letter topic")
                    .tag("topic", record.topic())
                    .register(meterRegistry)
                    .increment();
            publisher.accept(record, exception);
        }, backOff);
        handler.addNotRetryableExceptions(NonRetryableMessageException.class);
        return handler;
    }
}
