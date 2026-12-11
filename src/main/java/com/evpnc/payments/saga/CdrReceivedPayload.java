package com.evpnc.payments.saga;

/**
 * Canonical payload consumed from {@code ev.roaming.cdr-received.v1}.
 */
public record CdrReceivedPayload(
    String paymentId,
    long finalCdrMinor
) {
}
