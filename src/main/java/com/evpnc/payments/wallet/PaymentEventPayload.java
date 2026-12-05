package com.evpnc.payments.wallet;

public record PaymentEventPayload(
    String paymentId,
    String walletId,
    SagaPaymentState state,
    long minorAmount,
    String currency,
    boolean dunningRequired,
    String compensationReason
) {
}
