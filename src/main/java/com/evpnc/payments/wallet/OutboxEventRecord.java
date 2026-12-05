package com.evpnc.payments.wallet;

public record OutboxEventRecord(
    String topic,
    String partitionKey,
    String eventType,
    String payloadJson,
    CloudEventHeaders headers
) {
}
