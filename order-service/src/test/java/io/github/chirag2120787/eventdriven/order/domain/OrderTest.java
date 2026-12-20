package io.github.chirag2120787.eventdriven.order.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OrderTest {

    private static final Instant PLACED_AT = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant LATER = PLACED_AT.plusSeconds(5);

    @Test
    void newOrderIsPending() {
        Order order = Order.place("customer-1", new BigDecimal("49.90"), "EUR", PLACED_AT);

        assertThat(order.getId()).isNotNull();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.getCreatedAt()).isEqualTo(PLACED_AT);
        assertThat(order.getUpdatedAt()).isEqualTo(PLACED_AT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1.00"})
    void rejectsNonPositiveAmount(String amount) {
        assertThatThrownBy(() -> Order.place("customer-1", new BigDecimal(amount), "EUR", PLACED_AT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pendingOrderCanBePaid() {
        Order order = pendingOrder();

        order.markPaid(LATER);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        assertThat(order.getUpdatedAt()).isEqualTo(LATER);
    }

    @Test
    void pendingOrderCanBeCancelledWithReason() {
        Order order = pendingOrder();

        order.cancel("card declined", LATER);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getCancellationReason()).isEqualTo("card declined");
    }

    @Test
    void cancelledOrderCannotBePaid() {
        Order order = pendingOrder();
        order.cancel("card declined", LATER);

        assertThatThrownBy(() -> order.markPaid(LATER))
                .isInstanceOf(IllegalOrderTransitionException.class)
                .hasMessageContaining("CANCELLED to PAID");
    }

    @Test
    void paidOrderCannotBeCancelled() {
        Order order = pendingOrder();
        order.markPaid(LATER);

        assertThatThrownBy(() -> order.cancel("too late", LATER))
                .isInstanceOf(IllegalOrderTransitionException.class);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
    }

    private static Order pendingOrder() {
        return Order.place("customer-1", new BigDecimal("49.90"), "EUR", PLACED_AT);
    }
}
