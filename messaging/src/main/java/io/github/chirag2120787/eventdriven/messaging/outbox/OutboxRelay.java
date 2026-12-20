package io.github.chirag2120787.eventdriven.messaging.outbox;

import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionOperations;

/**
 * Polling publisher: moves committed outbox rows to Kafka.
 *
 * <p>Delivery is at-least-once. A crash between the broker ack and the commit that marks the row
 * as published sends the message again on the next run; consumers deduplicate on the message id.
 * Within a batch, messages are sent in creation order and only the prefix acknowledged by the
 * broker is marked as published, so a failure never lets a later message overtake an earlier one.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionOperations transactions;
    private final OutboxTracing tracing;
    private final OutboxProperties properties;
    private final Clock clock;
    private final Counter published;
    private final Counter failed;

    public OutboxRelay(
            OutboxRepository repository,
            KafkaTemplate<String, String> kafkaTemplate,
            TransactionOperations transactions,
            OutboxTracing tracing,
            OutboxProperties properties,
            Clock clock,
            MeterRegistry meterRegistry) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactions = transactions;
        this.tracing = tracing;
        this.properties = properties;
        this.clock = clock;
        this.published = Counter.builder("outbox.messages.published")
                .description("Outbox messages acknowledged by the broker")
                .register(meterRegistry);
        this.failed = Counter.builder("outbox.messages.failed")
                .description("Outbox publish attempts that failed and will be retried")
                .register(meterRegistry);
        Gauge.builder("outbox.messages.pending", repository, OutboxRepository::countByPublishedAtIsNull)
                .description("Outbox messages not yet published")
                .register(meterRegistry);
    }

    /** Drains the outbox: keeps going while batches come back full and fully published. */
    @Scheduled(fixedDelayString = "${outbox.poll-interval:500ms}")
    public void relayPending() {
        Integer relayed;
        do {
            relayed = transactions.execute(status -> relayBatch());
        } while (relayed != null && relayed == properties.batchSize());
    }

    private int relayBatch() {
        List<OutboxMessage> batch = repository.lockNextBatch(properties.batchSize());
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
        for (OutboxMessage message : batch) {
            sends.add(send(message));
        }

        int acknowledged = 0;
        for (int i = 0; i < batch.size(); i++) {
            OutboxMessage message = batch.get(i);
            if (!awaitAck(message, sends.get(i))) {
                break;
            }
            message.markPublished(clock.instant());
            acknowledged++;
        }
        published.increment(acknowledged);
        return acknowledged;
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxMessage message) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(message.getTopic(), message.getMessageKey(), message.getPayload());
        record.headers()
                .add(EventHeaders.MESSAGE_ID, message.getId().toString().getBytes(StandardCharsets.UTF_8))
                .add(EventHeaders.EVENT_TYPE, message.getEventType().getBytes(StandardCharsets.UTF_8));
        return tracing.continueTrace(message.getTraceParent(), "outbox relay " + message.getEventType(), () -> {
            try {
                return kafkaTemplate.send(record);
            } catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
        });
    }

    private boolean awaitAck(OutboxMessage message, CompletableFuture<SendResult<String, String>> send) {
        try {
            send.get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException | TimeoutException e) {
            failed.increment();
            log.warn("Publishing outbox message {} ({}) to {} failed, will retry",
                    message.getId(), message.getEventType(), message.getTopic(), e);
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
