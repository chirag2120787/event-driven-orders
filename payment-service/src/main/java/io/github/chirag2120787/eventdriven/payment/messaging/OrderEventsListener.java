package io.github.chirag2120787.eventdriven.payment.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.consumer.IdempotencyGuard;
import io.github.chirag2120787.eventdriven.messaging.consumer.InboundEvent;
import io.github.chirag2120787.eventdriven.payment.application.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
class OrderEventsListener {

    static final String CONSUMER = "payment-service.order-events";

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final IdempotencyGuard idempotencyGuard;
    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    OrderEventsListener(IdempotencyGuard idempotencyGuard, PaymentService paymentService, ObjectMapper objectMapper) {
        this.idempotencyGuard = idempotencyGuard;
        this.paymentService = paymentService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    @Transactional
    void onOrderEvent(ConsumerRecord<String, String> record) {
        InboundEvent event = InboundEvent.from(record);
        if (!OrderCreated.TYPE.equals(event.eventType())) {
            // Tolerant reader: new event types on the topic must not break this consumer.
            log.debug("Ignoring event type {}", event.eventType());
            return;
        }
        if (idempotencyGuard.claim(CONSUMER, event.messageId())) {
            paymentService.chargeOrder(event.payloadAs(OrderCreated.class, objectMapper));
        }
    }
}
