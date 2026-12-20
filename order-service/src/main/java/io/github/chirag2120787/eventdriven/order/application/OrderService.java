package io.github.chirag2120787.eventdriven.order.application;

import io.github.chirag2120787.eventdriven.contracts.OrderCreated;
import io.github.chirag2120787.eventdriven.contracts.Topics;
import io.github.chirag2120787.eventdriven.messaging.outbox.Outbox;
import io.github.chirag2120787.eventdriven.order.domain.Order;
import io.github.chirag2120787.eventdriven.order.domain.OrderRepository;
import io.github.chirag2120787.eventdriven.order.domain.OrderStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final Outbox outbox;
    private final Clock clock;
    private final MeterRegistry meterRegistry;

    public OrderService(OrderRepository orders, Outbox outbox, Clock clock, MeterRegistry meterRegistry) {
        this.orders = orders;
        this.outbox = outbox;
        this.clock = clock;
        this.meterRegistry = meterRegistry;
    }

    /** Saves the order and its OrderCreated event atomically; the outbox relay publishes it later. */
    @Transactional
    public Order placeOrder(PlaceOrderCommand command) {
        Order order = orders.save(
                Order.place(command.customerId(), command.amount(), command.currency(), clock.instant()));
        outbox.append(Topics.ORDER_EVENTS, order.getId().toString(), OrderCreated.TYPE, new OrderCreated(
                order.getId(), order.getCustomerId(), order.getAmount(), order.getCurrency(), order.getCreatedAt()));
        recordStatus(OrderStatus.PENDING);
        return order;
    }

    /** Saga step: the payment went through. */
    @Transactional
    public void markPaid(UUID orderId) {
        getOrder(orderId).markPaid(clock.instant());
        recordStatus(OrderStatus.PAID);
    }

    /** Saga step, compensating: the payment failed, so the order is cancelled. */
    @Transactional
    public void cancel(UUID orderId, String reason) {
        getOrder(orderId).cancel(reason, clock.instant());
        recordStatus(OrderStatus.CANCELLED);
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    /** Counts orders entering each saga state; PAID/CANCELLED vs PENDING is the conversion rate. */
    private void recordStatus(OrderStatus status) {
        meterRegistry.counter("orders.transitions", "status", status.name()).increment();
    }
}
