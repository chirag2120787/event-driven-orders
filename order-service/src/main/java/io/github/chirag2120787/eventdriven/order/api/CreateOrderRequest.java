package io.github.chirag2120787.eventdriven.order.api;

import io.github.chirag2120787.eventdriven.order.application.PlaceOrderCommand;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank @Size(max = 255) String customerId,
        @NotNull @DecimalMin("0.01") @Digits(integer = 17, fraction = 2) BigDecimal amount,
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be an ISO 4217 code like EUR") String currency) {

    PlaceOrderCommand toCommand() {
        return new PlaceOrderCommand(customerId, amount, currency);
    }
}
