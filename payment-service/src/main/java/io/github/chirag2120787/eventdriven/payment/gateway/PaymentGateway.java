package io.github.chirag2120787.eventdriven.payment.gateway;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Port to the payment service provider. Implementations must treat {@code idempotencyKey} as the
 * provider's idempotency key, so that a retried charge after a crash never bills the customer twice.
 */
public interface PaymentGateway {

    ChargeResult charge(UUID idempotencyKey, String customerId, BigDecimal amount, String currency);
}
