package io.github.chirag2120787.eventdriven.messaging.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class InboundEventTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    void readsEnvelopeHeadersAndTypedPayload() {
        UUID messageId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ConsumerRecord<String, String> record = record("""
                {"orderId":"%s","paymentId":"%s","reason":"declined","occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(orderId, UUID.randomUUID()));
        header(record, EventHeaders.MESSAGE_ID, messageId.toString());
        header(record, EventHeaders.EVENT_TYPE, PaymentFailed.TYPE);

        InboundEvent event = InboundEvent.from(record);
        PaymentFailed payload = event.payloadAs(PaymentFailed.class, objectMapper);

        assertThat(event.messageId()).isEqualTo(messageId);
        assertThat(event.eventType()).isEqualTo(PaymentFailed.TYPE);
        assertThat(payload.orderId()).isEqualTo(orderId);
        assertThat(payload.occurredAt()).isEqualTo(Instant.parse("2026-01-01T10:00:00Z"));
    }

    @Test
    void missingMessageIdIsNotRetryable() {
        ConsumerRecord<String, String> record = record("{}");
        header(record, EventHeaders.EVENT_TYPE, PaymentFailed.TYPE);

        assertThatThrownBy(() -> InboundEvent.from(record))
                .isInstanceOf(NonRetryableMessageException.class)
                .hasMessageContaining(EventHeaders.MESSAGE_ID);
    }

    @Test
    void malformedMessageIdIsNotRetryable() {
        ConsumerRecord<String, String> record = record("{}");
        header(record, EventHeaders.MESSAGE_ID, "not-a-uuid");
        header(record, EventHeaders.EVENT_TYPE, PaymentFailed.TYPE);

        assertThatThrownBy(() -> InboundEvent.from(record)).isInstanceOf(NonRetryableMessageException.class);
    }

    @Test
    void unreadablePayloadIsNotRetryable() {
        InboundEvent event = new InboundEvent(UUID.randomUUID(), PaymentFailed.TYPE, "{not json");

        assertThatThrownBy(() -> event.payloadAs(PaymentFailed.class, objectMapper))
                .isInstanceOf(NonRetryableMessageException.class);
    }

    private static ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>("payment-events", 0, 42L, "key", value);
    }

    private static void header(ConsumerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
