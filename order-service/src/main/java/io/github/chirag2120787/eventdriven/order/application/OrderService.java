package io.github.chirag2120787.eventdriven.order.application;

import io.github.chirag2120787.eventdriven.order.domain.Order;
import io.github.chirag2120787.eventdriven.order.domain.OrderRepository;
import java.time.Clock;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orders;
    private final Clock clock;

    public OrderService(OrderRepository orders, Clock clock) {
        this.orders = orders;
        this.clock = clock;
    }

    @Transactional
    public Order placeOrder(PlaceOrderCommand command) {
        Order order = Order.place(command.customerId(), command.amount(), command.currency(), clock.instant());
        return orders.save(order);
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }
}
