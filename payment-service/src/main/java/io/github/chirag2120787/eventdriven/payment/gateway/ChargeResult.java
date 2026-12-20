package io.github.chirag2120787.eventdriven.payment.gateway;

/** Answer of the payment provider. {@code declineReason} is set only when the charge was declined. */
public record ChargeResult(boolean approved, String declineReason) {

    public static ChargeResult approve() {
        return new ChargeResult(true, null);
    }

    public static ChargeResult decline(String reason) {
        return new ChargeResult(false, reason);
    }
}
