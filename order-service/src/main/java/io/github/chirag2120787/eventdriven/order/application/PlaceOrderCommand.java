package io.github.chirag2120787.eventdriven.order.application;

import java.math.BigDecimal;

public record PlaceOrderCommand(String customerId, BigDecimal amount, String currency) {
}
