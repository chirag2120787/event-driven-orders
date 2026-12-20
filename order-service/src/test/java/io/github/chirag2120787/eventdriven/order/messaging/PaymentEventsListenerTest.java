package io.github.chirag2120787.eventdriven.order.messaging;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.chirag2120787.eventdriven.contracts.EventHeaders;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.messaging.consumer.IdempotencyGuard;
import io.github.chirag2120787.eventdriven.messaging.consumer.NonRetryableMessageException;
import io.github.chirag2120787.eventdriven.order.application.OrderService;
import io.github.chirag2120787.eventdriven.order.domain.IllegalOrderTransitionException;
import io.github.chirag2120787.eventdriven.order.domain.OrderStatus;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class PaymentEventsListenerTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final IdempotencyGuard idempotencyGuard = mock(IdempotencyGuard.class);
    private final OrderService orderService = mock(OrderService.class);
    private final PaymentEventsListener listener =
            new PaymentEventsListener(idempotencyGuard, orderService, objectMapper);

    private final UUID orderId = UUID.randomUUID();
    private final UUID messageId = UUID.randomUUID();

    @Test
    void paymentCompletedMarksOrderPaid() throws Exception {
        given(idempotencyGuard.claim(PaymentEventsListener.CONSUMER, messageId)).willReturn(true);

        listener.onPaymentEvent(record(PaymentCompleted.TYPE, new PaymentCompleted(
                orderId, UUID.randomUUID(), new BigDecimal("49.90"), "EUR", Instant.now())));

        verify(orderService).markPaid(orderId);
    }

    @Test
    void paymentFailedCancelsOrderWithReason() throws Exception {
        given(idempotencyGuard.claim(PaymentEventsListener.CONSUMER, messageId)).willReturn(true);

        listener.onPaymentEvent(record(PaymentFailed.TYPE,
                new PaymentFailed(orderId, UUID.randomUUID(), "declined", Instant.now())));

        verify(orderService).cancel(orderId, "declined");
    }

    @Test
    void duplicateDeliveryIsSkipped() throws Exception {
        given(idempotencyGuard.claim(PaymentEventsListener.CONSUMER, messageId)).willReturn(false);

        listener.onPaymentEvent(record(PaymentFailed.TYPE,
                new PaymentFailed(orderId, UUID.randomUUID(), "declined", Instant.now())));

        verifyNoInteractions(orderService);
    }

    @Test
    void unknownEventTypeIsIgnored() throws Exception {
        listener.onPaymentEvent(record("PaymentRefunded", "{}"));

        verifyNoInteractions(idempotencyGuard, orderService);
    }

    @Test
    void forbiddenTransitionIsNotRetryable() throws Exception {
        given(idempotencyGuard.claim(any(), eq(messageId))).willReturn(true);
        willThrow(new IllegalOrderTransitionException(orderId, OrderStatus.CANCELLED, OrderStatus.PAID))
                .given(orderService).markPaid(orderId);

        ConsumerRecord<String, String> record = record(PaymentCompleted.TYPE, new PaymentCompleted(
                orderId, UUID.randomUUID(), new BigDecimal("49.90"), "EUR", Instant.now()));

        assertThatThrownBy(() -> listener.onPaymentEvent(record))
                .isInstanceOf(NonRetryableMessageException.class)
                .hasCauseInstanceOf(IllegalOrderTransitionException.class);
    }

    private ConsumerRecord<String, String> record(String eventType, Object payload) throws Exception {
        String json = payload instanceof String raw ? raw : objectMapper.writeValueAsString(payload);
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>("payment-events", 0, 0L, orderId.toString(), json);
        record.headers()
                .add(EventHeaders.MESSAGE_ID, messageId.toString().getBytes(StandardCharsets.UTF_8))
                .add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
