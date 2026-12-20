package io.github.chirag2120787.eventdriven.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Outcome of charging one order. At most one payment exists per order (unique constraint). */
@Entity
@Table(name = "payments")
public class Payment {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID orderId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    private String failureReason;

    @Column(nullable = false)
    private Instant createdAt;

    protected Payment() {
        // for JPA
    }

    private Payment(UUID orderId, BigDecimal amount, String currency, PaymentStatus status, String failureReason,
            Instant createdAt) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.amount = amount;
        this.currency = currency;
        this.status = status;
        this.failureReason = failureReason;
        this.createdAt = createdAt;
    }

    public static Payment completed(UUID orderId, BigDecimal amount, String currency, Instant now) {
        return new Payment(orderId, amount, currency, PaymentStatus.COMPLETED, null, now);
    }

    public static Payment failed(UUID orderId, BigDecimal amount, String currency, String reason, Instant now) {
        return new Payment(orderId, amount, currency, PaymentStatus.FAILED, reason, now);
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
