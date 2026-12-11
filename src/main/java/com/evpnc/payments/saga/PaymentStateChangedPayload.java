package com.evpnc.payments.saga;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import java.time.Instant;

/**
 * Canonical payload published to {@code ev.payment.payment-state-changed.v1}.
 */
public record PaymentStateChangedPayload(
    String paymentId,
    String driverRef,
    PaymentState state,
    long minorAmount,
    String currency,
    Instant occurredAt
) {
}
