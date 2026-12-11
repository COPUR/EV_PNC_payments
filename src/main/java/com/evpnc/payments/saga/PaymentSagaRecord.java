package com.evpnc.payments.saga;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import java.time.Instant;

/**
 * Durable PostgreSQL projection of a payment orchestration saga.
 */
public record PaymentSagaRecord(
    String paymentId,
    String driverRef,
    long preAuthMinor,
    Long capturedMinor,
    String currency,
    PaymentState state,
    int pspCaptureCount,
    Instant updatedAt
) {
}
