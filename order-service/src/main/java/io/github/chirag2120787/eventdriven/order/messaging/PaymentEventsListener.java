package io.github.chirag2120787.eventdriven.order.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.consumer.IdempotencyGuard;
import io.github.chirag2120787.eventdriven.messaging.consumer.InboundEvent;
import io.github.chirag2120787.eventdriven.messaging.consumer.NonRetryableMessageException;
import io.github.chirag2120787.eventdriven.order.application.OrderNotFoundException;
import io.github.chirag2120787.eventdriven.order.application.OrderService;
import io.github.chirag2120787.eventdriven.order.domain.IllegalOrderTransitionException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Drives the order saga from payment outcomes: PENDING -> PAID or PENDING -> CANCELLED. */
@Component
class PaymentEventsListener {

    static final String CONSUMER = "order-service.payment-events";

    private static final Logger log = LoggerFactory.getLogger(PaymentEventsListener.class);

    private final IdempotencyGuard idempotencyGuard;
    private final OrderService orderService;
    private final ObjectMapper objectMapper;

    PaymentEventsListener(IdempotencyGuard idempotencyGuard, OrderService orderService, ObjectMapper objectMapper) {
        this.idempotencyGuard = idempotencyGuard;
        this.orderService = orderService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.PAYMENT_EVENTS)
    @Transactional
    void onPaymentEvent(ConsumerRecord<String, String> record) {
        InboundEvent event = InboundEvent.from(record);
        switch (event.eventType()) {
            case PaymentCompleted.TYPE -> {
                if (idempotencyGuard.claim(CONSUMER, event.messageId())) {
                    PaymentCompleted payment = event.payloadAs(PaymentCompleted.class, objectMapper);
                    applySagaStep(event, () -> orderService.markPaid(payment.orderId()));
                }
            }
            case PaymentFailed.TYPE -> {
                if (idempotencyGuard.claim(CONSUMER, event.messageId())) {
                    PaymentFailed payment = event.payloadAs(PaymentFailed.class, objectMapper);
                    applySagaStep(event, () -> orderService.cancel(payment.orderId(), payment.reason()));
                }
            }
            // Tolerant reader: new event types on the topic must not break this consumer.
            default -> log.debug("Ignoring event type {}", event.eventType());
        }
    }

    /**
     * A missing order or a forbidden transition will fail the same way on every retry, so the
     * record goes straight to the dead-letter topic for a human to look at.
     */
    private static void applySagaStep(InboundEvent event, Runnable step) {
        try {
            step.run();
        } catch (OrderNotFoundException | IllegalOrderTransitionException e) {
            throw new NonRetryableMessageException(
                    "Cannot apply %s %s: %s".formatted(event.eventType(), event.messageId(), e.getMessage()), e);
        }
    }
}
