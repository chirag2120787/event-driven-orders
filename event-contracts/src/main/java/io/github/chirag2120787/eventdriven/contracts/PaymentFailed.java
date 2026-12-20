package io.github.chirag2120787.eventdriven.contracts;

import java.time.Instant;
import java.util.UUID;

/** Published by payment-service when the charge was declined. The order gets cancelled. */
public record PaymentFailed(
        UUID orderId,
        UUID paymentId,
        String reason,
        Instant occurredAt) {

    public static final String TYPE = "PaymentFailed";
}
