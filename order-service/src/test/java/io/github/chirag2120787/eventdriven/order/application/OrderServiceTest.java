package io.github.chirag2120787.eventdriven.order.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.outbox.Outbox;
import io.github.chirag2120787.eventdriven.order.domain.Order;
import io.github.chirag2120787.eventdriven.order.domain.OrderRepository;
import io.github.chirag2120787.eventdriven.order.domain.OrderStatus;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class OrderServiceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

    private final OrderRepository orders = mock(OrderRepository.class);
    private final Outbox outbox = mock(Outbox.class);
    private final OrderService service = new OrderService(orders, outbox, Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void placingAnOrderStoresItAndAppendsOrderCreatedKeyedByOrderId() {
        given(orders.save(any(Order.class))).willAnswer(invocation -> invocation.getArgument(0));

        Order order = service.placeOrder(new PlaceOrderCommand("customer-1", new BigDecimal("49.90"), "EUR"));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        ArgumentCaptor<Object> event = ArgumentCaptor.forClass(Object.class);
        verify(outbox).append(eq(Topics.ORDER_EVENTS), eq(order.getId().toString()), eq(OrderCreated.TYPE),
                event.capture());
        assertThat(event.getValue()).isEqualTo(
                new OrderCreated(order.getId(), "customer-1", new BigDecimal("49.90"), "EUR", NOW));
    }
}
