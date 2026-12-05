package com.evpnc.payments.wallet;

public enum SagaPaymentState {
    AUTHORIZED,
    CAPTURED,
    RELEASED,
    COMPENSATED_RELEASED,
    COMPENSATION_FAILED,
    REFUNDED
}
