package io.github.chirag2120787.eventdriven.payment.gateway;

import java.math.BigDecimal;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** @param approvalLimit charges above this amount are declined, which makes the failure path easy to try */
@ConfigurationProperties("payment.simulation")
public record SimulationProperties(@DefaultValue("1000.00") BigDecimal approvalLimit) {
}
