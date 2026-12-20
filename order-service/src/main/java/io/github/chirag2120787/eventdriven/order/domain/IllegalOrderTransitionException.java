package io.github.chirag2120787.eventdriven.order.domain;

import java.util.UUID;

/** Thrown when an event asks for a state change the saga does not allow, e.g. PAID after CANCELLED. */
public class IllegalOrderTransitionException extends RuntimeException {

    public IllegalOrderTransitionException(UUID orderId, OrderStatus from, OrderStatus to) {
        super("Order %s cannot move from %s to %s".formatted(orderId, from, to));
    }
}
