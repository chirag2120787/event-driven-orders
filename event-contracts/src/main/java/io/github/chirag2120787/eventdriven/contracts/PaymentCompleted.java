package io.github.chirag2120787.eventdriven.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published by payment-service when the order amount was charged successfully. */
public record PaymentCompleted(
        UUID orderId,
        UUID paymentId,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {

    public static final String TYPE = "PaymentCompleted";
}
