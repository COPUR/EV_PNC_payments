package com.evpnc.payments.wallet;

public record OutboxEventRecord(
    String topic,
    String partitionKey,
    String eventType,
    long minorAmount,
    String currency,
    boolean dunningRequired,
    String compensationReason,
    CloudEventHeaders headers
) {
}
