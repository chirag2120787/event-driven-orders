package io.github.chirag2120787.eventdriven.order;

import static io.github.chirag2120787.eventdriven.messaging.testing.KafkaTestClient.header;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.testing.IntegrationTest;
import io.github.chirag2120787.eventdriven.messaging.testing.KafkaTestClient;
import io.github.chirag2120787.eventdriven.order.application.OrderService;
import io.github.chirag2120787.eventdriven.order.application.PlaceOrderCommand;
import io.github.chirag2120787.eventdriven.order.domain.OrderRepository;
import io.github.chirag2120787.eventdriven.order.domain.OrderStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.RequestEntity;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

@IntegrationTest
class OrderSagaIntegrationTest {

    @Autowired
    private TestRestTemplate http;

    @Autowired
    private KafkaTestClient kafka;

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void placedOrderIsPublishedAsOrderCreatedThroughTheOutbox() throws Exception {
        ResponseEntity<Map<String, Object>> response = http.exchange(
                RequestEntity.post("/api/orders").body(Map.of(
                        "customerId", "customer-1", "amount", "49.90", "currency", "EUR")),
                new ParameterizedTypeReference<>() { });

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String orderId = (String) response.getBody().get("id");

        ConsumerRecord<String, String> record = kafka.awaitRecord(Topics.ORDER_EVENTS, orderId);
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo(OrderCreated.TYPE);
        assertThat(header(record, EventHeaders.MESSAGE_ID)).isNotBlank();
        OrderCreated event = objectMapper.readValue(record.value(), OrderCreated.class);
        assertThat(event.orderId()).hasToString(orderId);
        assertThat(event.amount()).isEqualByComparingTo("49.90");
        await().untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM outbox_messages WHERE message_key = ? AND published_at IS NOT NULL",
                Long.class, orderId)).isEqualTo(1));
    }

    @Test
    void paymentCompletedMarksOrderPaidAndRedeliveryIsProcessedOnce() {
        UUID orderId = placeOrder();
        UUID messageId = UUID.randomUUID();
        String payload = """
                {"orderId":"%s","paymentId":"%s","amount":49.90,"currency":"EUR","occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(orderId, UUID.randomUUID());

        kafka.sendEvent(Topics.PAYMENT_EVENTS, orderId.toString(), PaymentCompleted.TYPE, messageId, payload);
        kafka.sendEvent(Topics.PAYMENT_EVENTS, orderId.toString(), PaymentCompleted.TYPE, messageId, payload);

        await().untilAsserted(() -> assertThat(duplicatesSkipped()).isGreaterThanOrEqualTo(1));
        assertThat(orders.findById(orderId)).get().extracting("status").isEqualTo(OrderStatus.PAID);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_messages WHERE message_id = ?",
                Long.class, messageId)).isEqualTo(1);
        // Without deduplication the second delivery would hit PAID -> PAID and be dead-lettered.
        assertThat(kafka.recordsWithin(deadLetterTopic(), orderId.toString(), Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void paymentFailedCancelsOrderWithReason() {
        UUID orderId = placeOrder();

        kafka.sendEvent(Topics.PAYMENT_EVENTS, orderId.toString(), PaymentFailed.TYPE, UUID.randomUUID(), """
                {"orderId":"%s","paymentId":"%s","reason":"card declined","occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(orderId, UUID.randomUUID()));

        await().untilAsserted(() -> assertThat(orders.findById(orderId)).get()
                .satisfies(order -> {
                    assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
                    assertThat(order.getCancellationReason()).isEqualTo("card declined");
                }));
    }

    @Test
    void recordWithoutEnvelopeHeadersIsDeadLettered() {
        String key = UUID.randomUUID().toString();

        kafka.sendRaw(Topics.PAYMENT_EVENTS, key, "not even json");

        ConsumerRecord<String, String> dead = kafka.awaitRecord(deadLetterTopic(), key);
        assertThat(dead.value()).isEqualTo("not even json");
        assertThat(header(dead, "kafka_dlt-exception-cause-fqcn")).endsWith("NonRetryableMessageException");
    }

    @Test
    void paymentForAlreadyCancelledOrderIsDeadLetteredAndOrderStaysCancelled() {
        UUID orderId = placeOrder();
        orderService.cancel(orderId, "customer withdrew");

        kafka.sendEvent(Topics.PAYMENT_EVENTS, orderId.toString(), PaymentCompleted.TYPE, UUID.randomUUID(), """
                {"orderId":"%s","paymentId":"%s","amount":49.90,"currency":"EUR","occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(orderId, UUID.randomUUID()));

        ConsumerRecord<String, String> dead = kafka.awaitRecord(deadLetterTopic(), orderId.toString());
        assertThat(header(dead, "kafka_dlt-exception-message")).contains("CANCELLED to PAID");
        assertThat(orders.findById(orderId)).get().extracting("status").isEqualTo(OrderStatus.CANCELLED);
    }

    private UUID placeOrder() {
        return orderService.placeOrder(new PlaceOrderCommand("customer-1", new BigDecimal("49.90"), "EUR")).getId();
    }

    private double duplicatesSkipped() {
        var counter = meterRegistry.find("messaging.messages.duplicate").counter();
        return counter == null ? 0 : counter.count();
    }

    private static String deadLetterTopic() {
        return Topics.deadLetterTopicOf(Topics.PAYMENT_EVENTS);
    }
}
