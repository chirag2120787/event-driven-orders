package io.github.chirag2120787.eventdriven.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published by order-service when a customer places an order. Starts the payment saga. */
public record OrderCreated(
        UUID orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {

    public static final String TYPE = "OrderCreated";
}
