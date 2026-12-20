package io.github.chirag2120787.eventdriven.order.domain;

/**
 * Saga state of an order. {@code PENDING} is the only non-terminal state: the payment outcome moves
 * it to {@code PAID} or {@code CANCELLED} and nothing moves it afterwards.
 */
public enum OrderStatus {
    PENDING,
    PAID,
    CANCELLED;

    boolean canTransitionTo(OrderStatus target) {
        return this == PENDING && target != PENDING;
    }
}
