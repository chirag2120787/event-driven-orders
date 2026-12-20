package io.github.chirag2120787.eventdriven.payment.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.PaymentCompleted;
import io.github.chirag2120787.eventdriven.contracts.PaymentFailed;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.outbox.Outbox;
import io.github.chirag2120787.eventdriven.payment.domain.Payment;
import io.github.chirag2120787.eventdriven.payment.domain.PaymentRepository;
import io.github.chirag2120787.eventdriven.payment.domain.PaymentStatus;
import io.github.chirag2120787.eventdriven.payment.gateway.ChargeResult;
import io.github.chirag2120787.eventdriven.payment.gateway.PaymentGateway;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class PaymentServiceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

    private final PaymentRepository payments = mock(PaymentRepository.class);
    private final PaymentGateway gateway = mock(PaymentGateway.class);
    private final Outbox outbox = mock(Outbox.class);
    private final PaymentService service =
            new PaymentService(payments, gateway, outbox, Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry());

    private final OrderCreated order =
            new OrderCreated(UUID.randomUUID(), "customer-1", new BigDecimal("49.90"), "EUR", NOW);

    @BeforeEach
    void setUp() {
        given(payments.save(any(Payment.class))).willAnswer(invocation -> invocation.getArgument(0));
    }

    @Test
    void approvedChargeStoresCompletedPaymentAndAppendsPaymentCompleted() {
        given(gateway.charge(order.orderId(), "customer-1", order.amount(), "EUR")).willReturn(ChargeResult.approve());

        service.chargeOrder(order);

        Payment payment = savedPayment();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        verify(outbox).append(Topics.PAYMENT_EVENTS, order.orderId().toString(), PaymentCompleted.TYPE,
                new PaymentCompleted(order.orderId(), payment.getId(), order.amount(), "EUR", NOW));
    }

    @Test
    void declinedChargeStoresFailedPaymentAndAppendsPaymentFailed() {
        given(gateway.charge(any(), anyString(), any(), anyString())).willReturn(ChargeResult.decline("limit"));

        service.chargeOrder(order);

        Payment payment = savedPayment();
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        verify(outbox).append(Topics.PAYMENT_EVENTS, order.orderId().toString(), PaymentFailed.TYPE,
                new PaymentFailed(order.orderId(), payment.getId(), "limit", NOW));
    }

    @Test
    void alreadyChargedOrderIsNotChargedAgain() {
        given(payments.existsByOrderId(order.orderId())).willReturn(true);

        service.chargeOrder(order);

        verifyNoInteractions(gateway, outbox);
        verify(payments, never()).save(any());
    }

    private Payment savedPayment() {
        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(payments).save(captor.capture());
        return captor.getValue();
    }
}
