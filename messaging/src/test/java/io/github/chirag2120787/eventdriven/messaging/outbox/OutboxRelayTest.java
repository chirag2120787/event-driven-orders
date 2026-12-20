package io.github.chirag2120787.eventdriven.messaging.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionOperations;

class OutboxRelayTest {

    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

    private final OutboxRepository repository = mock(OutboxRepository.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        relay = new OutboxRelay(
                repository,
                kafkaTemplate,
                TransactionOperations.withoutTransaction(),
                new OutboxTracing(Tracer.NOOP, Propagator.NOOP),
                new OutboxProperties(10, Duration.ofSeconds(1), Duration.ofDays(7)),
                Clock.fixed(NOW, ZoneOffset.UTC),
                meterRegistry);
    }

    @Test
    void publishesMessageWithKeyAndHeadersAndMarksItPublished() {
        OutboxMessage message = message("order-1");
        given(repository.lockNextBatch(anyInt())).willReturn(List.of(message));
        given(kafkaTemplate.send(anyRecord())).willReturn(acknowledged());

        relay.relayPending();

        ProducerRecord<String, String> record = sentRecord();
        assertThat(record.topic()).isEqualTo("order-events");
        assertThat(record.key()).isEqualTo("order-1");
        assertThat(record.value()).isEqualTo("{\"orderId\":\"order-1\"}");
        assertThat(header(record, EventHeaders.MESSAGE_ID)).isEqualTo(message.getId().toString());
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo("OrderCreated");
        assertThat(message.getPublishedAt()).isEqualTo(NOW);
        assertThat(meterRegistry.counter("outbox.messages.published").count()).isEqualTo(1);
    }

    @Test
    void stopsAtFirstFailureSoLaterMessagesDoNotOvertakeEarlierOnes() {
        OutboxMessage first = message("order-1");
        OutboxMessage second = message("order-2");
        OutboxMessage third = message("order-3");
        given(repository.lockNextBatch(anyInt())).willReturn(List.of(first, second, third));
        given(kafkaTemplate.send(anyRecord()))
                .willReturn(acknowledged())
                .willReturn(CompletableFuture.failedFuture(new TimeoutException("broker unavailable")))
                .willReturn(acknowledged());

        relay.relayPending();

        assertThat(first.getPublishedAt()).isEqualTo(NOW);
        assertThat(second.getPublishedAt()).isNull();
        assertThat(third.getPublishedAt()).isNull();
        assertThat(meterRegistry.counter("outbox.messages.failed").count()).isEqualTo(1);
    }

    @Test
    void treatsSynchronousSendErrorsLikeFailedAcks() {
        OutboxMessage message = message("order-1");
        given(repository.lockNextBatch(anyInt())).willReturn(List.of(message));
        given(kafkaTemplate.send(anyRecord())).willThrow(new IllegalStateException("producer closed"));

        relay.relayPending();

        assertThat(message.getPublishedAt()).isNull();
    }

    private static OutboxMessage message(String key) {
        return new OutboxMessage("order-events", key, "OrderCreated", "{\"orderId\":\"" + key + "\"}", null, NOW);
    }

    @SuppressWarnings("unchecked")
    private static ProducerRecord<String, String> anyRecord() {
        return any(ProducerRecord.class);
    }

    private static CompletableFuture<SendResult<String, String>> acknowledged() {
        return CompletableFuture.completedFuture(null);
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<String, String> sentRecord() {
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
