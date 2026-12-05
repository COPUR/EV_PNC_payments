package com.evpnc.payments.wallet;

public record CommandMetadata(
    String tenantId,
    String idempotencyKey,
    String requestId,
    String traceparent
) {
}
