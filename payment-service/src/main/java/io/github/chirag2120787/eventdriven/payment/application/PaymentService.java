package io.github.chirag2120787.eventdriven.payment.application;

import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.outbox.Outbox;
import io.github.chirag2120787.eventdriven.payment.domain.Payment;
import io.github.chirag2120787.eventdriven.payment.domain.PaymentRepository;
import io.github.chirag2120787.eventdriven.payment.gateway.ChargeResult;
import io.github.chirag2120787.eventdriven.payment.gateway.PaymentGateway;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final PaymentGateway gateway;
    private final Outbox outbox;
    private final Clock clock;
    private final MeterRegistry meterRegistry;

    public PaymentService(PaymentRepository payments, PaymentGateway gateway, Outbox outbox, Clock clock,
            MeterRegistry meterRegistry) {
        this.payments = payments;
        this.gateway = gateway;
        this.outbox = outbox;
        this.clock = clock;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Charges the order and records the outcome together with the resulting event. The order id is
     * passed to the provider as idempotency key, so a retry after a rollback cannot double-charge.
     */
    @Transactional
    public void chargeOrder(OrderCreated order) {
        if (payments.existsByOrderId(order.orderId())) {
            log.info("Order {} was already charged, ignoring", order.orderId());
            return;
        }
        ChargeResult result = gateway.charge(order.orderId(), order.customerId(), order.amount(), order.currency());
        String key = order.orderId().toString();
        if (result.approved()) {
            Payment payment = payments.save(
                    Payment.completed(order.orderId(), order.amount(), order.currency(), clock.instant()));
            outbox.append(Topics.PAYMENT_EVENTS, key, PaymentCompleted.TYPE, new PaymentCompleted(
                    order.orderId(), payment.getId(), payment.getAmount(), payment.getCurrency(),
                    payment.getCreatedAt()));
        } else {
            Payment payment = payments.save(Payment.failed(
                    order.orderId(), order.amount(), order.currency(), result.declineReason(), clock.instant()));
            outbox.append(Topics.PAYMENT_EVENTS, key, PaymentFailed.TYPE, new PaymentFailed(
                    order.orderId(), payment.getId(), payment.getFailureReason(), payment.getCreatedAt()));
        }
        meterRegistry.counter("payments.processed", "approved", String.valueOf(result.approved())).increment();
    }
}
