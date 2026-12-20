package io.github.chirag2120787.eventdriven.order.api;

import io.github.chirag2120787.eventdriven.order.application.OrderService;
import io.github.chirag2120787.eventdriven.order.domain.Order;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Orders are settled asynchronously: POST returns 202 with the order in PENDING, and clients
 * poll GET until the payment saga has moved it to PAID or CANCELLED.
 */
@RestController
@RequestMapping("/api/orders")
class OrderController {

    private final OrderService orderService;

    OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest request) {
        Order order = orderService.placeOrder(request.toCommand());
        URI location = URI.create("/api/orders/" + order.getId());
        return ResponseEntity.accepted().location(location).body(OrderResponse.from(order));
    }

    @GetMapping("/{orderId}")
    OrderResponse get(@PathVariable UUID orderId) {
        return OrderResponse.from(orderService.getOrder(orderId));
    }
}
