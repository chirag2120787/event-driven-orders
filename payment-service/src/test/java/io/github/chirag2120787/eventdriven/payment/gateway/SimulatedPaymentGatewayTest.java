package io.github.chirag2120787.eventdriven.payment.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SimulatedPaymentGatewayTest {

    private final SimulatedPaymentGateway gateway =
            new SimulatedPaymentGateway(new SimulationProperties(new BigDecimal("1000.00")));

    @Test
    void approvesAmountsUpToTheLimit() {
        assertThat(charge("1000.00").approved()).isTrue();
    }

    @Test
    void declinesAmountsAboveTheLimitWithReason() {
        ChargeResult result = charge("1000.01");

        assertThat(result.approved()).isFalse();
        assertThat(result.declineReason()).isEqualTo("Amount exceeds approval limit of 1000.00 EUR");
    }

    private ChargeResult charge(String amount) {
        return gateway.charge(UUID.randomUUID(), "customer-1", new BigDecimal(amount), "EUR");
    }
}
