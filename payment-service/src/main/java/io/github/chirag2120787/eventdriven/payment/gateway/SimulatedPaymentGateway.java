package io.github.chirag2120787.eventdriven.payment.gateway;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.stereotype.Component;

/** Deterministic stand-in for a real provider: approves everything up to a configurable limit. */
@Component
class SimulatedPaymentGateway implements PaymentGateway {

    private final SimulationProperties properties;

    SimulatedPaymentGateway(SimulationProperties properties) {
        this.properties = properties;
    }

    @Override
    public ChargeResult charge(UUID idempotencyKey, String customerId, BigDecimal amount, String currency) {
        if (amount.compareTo(properties.approvalLimit()) > 0) {
            return ChargeResult.decline("Amount exceeds approval limit of %s %s"
                    .formatted(properties.approvalLimit().toPlainString(), currency));
        }
        return ChargeResult.approve();
    }
}
