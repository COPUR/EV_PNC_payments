package com.evpnc.payments.wallet;

import java.time.Instant;
import java.time.LocalDate;

public record PaymentHoldRecord(
    String paymentId,
    String tenantId,
    String walletId,
    String mandateId,
    String sessionId,
    String cdrId,
    String driverRef,
    long preAuthMinor,
    long settledMinor,
    String currency,
    SagaPaymentState state,
    String pspReference,
    boolean dunningRequired,
    String compensationReason,
    LocalDate occurredDayUtc,
    Instant updatedAt
) {
}
