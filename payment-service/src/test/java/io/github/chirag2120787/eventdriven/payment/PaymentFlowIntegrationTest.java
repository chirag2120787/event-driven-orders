package io.github.chirag2120787.eventdriven.payment;

import static io.github.chirag2120787.eventdriven.messaging.testing.KafkaTestClient.header;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.testing.IntegrationTest;
import io.github.chirag2120787.eventdriven.messaging.testing.KafkaTestClient;
import io.github.chirag2120787.eventdriven.payment.domain.PaymentStatus;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

@IntegrationTest
class PaymentFlowIntegrationTest {

    @Autowired
    private KafkaTestClient kafka;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void orderWithinLimitIsChargedAndPaymentCompletedIsPublished() throws Exception {
        UUID orderId = UUID.randomUUID();

        kafka.sendEvent(Topics.ORDER_EVENTS, orderId.toString(), OrderCreated.TYPE, UUID.randomUUID(),
                orderCreated(orderId, "49.90"));

        ConsumerRecord<String, String> record = kafka.awaitRecord(Topics.PAYMENT_EVENTS, orderId.toString());
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo(PaymentCompleted.TYPE);
        PaymentCompleted event = objectMapper.readValue(record.value(), PaymentCompleted.class);
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.amount()).isEqualByComparingTo("49.90");
        assertThat(paymentStatus(orderId)).isEqualTo(PaymentStatus.COMPLETED.name());
    }

    @Test
    void orderAboveLimitIsDeclinedAndPaymentFailedIsPublished() throws Exception {
        UUID orderId = UUID.randomUUID();

        kafka.sendEvent(Topics.ORDER_EVENTS, orderId.toString(), OrderCreated.TYPE, UUID.randomUUID(),
                orderCreated(orderId, "5000.00"));

        ConsumerRecord<String, String> record = kafka.awaitRecord(Topics.PAYMENT_EVENTS, orderId.toString());
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo(PaymentFailed.TYPE);
        assertThat(objectMapper.readValue(record.value(), PaymentFailed.class).reason())
                .isEqualTo("Amount exceeds approval limit of 1000.00 EUR");
        assertThat(paymentStatus(orderId)).isEqualTo(PaymentStatus.FAILED.name());
    }

    @Test
    void redeliveredOrderCreatedChargesOnceAndPublishesOneEvent() {
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        String payload = orderCreated(orderId, "49.90");

        kafka.sendEvent(Topics.ORDER_EVENTS, orderId.toString(), OrderCreated.TYPE, messageId, payload);
        kafka.sendEvent(Topics.ORDER_EVENTS, orderId.toString(), OrderCreated.TYPE, messageId, payload);
        // Same order under a new message id, e.g. an upstream replay: caught by the unique order_id.
        kafka.sendEvent(Topics.ORDER_EVENTS, orderId.toString(), OrderCreated.TYPE, UUID.randomUUID(), payload);

        assertThat(kafka.recordsWithin(Topics.PAYMENT_EVENTS, orderId.toString(), Duration.ofSeconds(5)))
                .hasSize(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payments WHERE order_id = ?", Long.class, orderId))
                .isEqualTo(1);
    }

    @Test
    void unreadableOrderCreatedIsDeadLettered() {
        String key = UUID.randomUUID().toString();

        kafka.sendEvent(Topics.ORDER_EVENTS, key, OrderCreated.TYPE, UUID.randomUUID(), "{\"orderId\": 42");

        ConsumerRecord<String, String> dead =
                kafka.awaitRecord(Topics.deadLetterTopicOf(Topics.ORDER_EVENTS), key);
        assertThat(header(dead, "kafka_dlt-exception-cause-fqcn")).endsWith("NonRetryableMessageException");
    }

    private String paymentStatus(UUID orderId) {
        return jdbc.queryForObject("SELECT status FROM payments WHERE order_id = ?", String.class, orderId);
    }

    private static String orderCreated(UUID orderId, String amount) {
        return """
                {"orderId":"%s","customerId":"customer-1","amount":%s,"currency":"EUR","occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(orderId, amount);
    }
}
