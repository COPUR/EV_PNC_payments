package com.evpnc.payments.saga;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import java.time.Instant;

/**
 * Durable transactional outbox row queued for Kafka publication.
 */
public record OutboxEventRecord(
    String eventId,
    String topic,
    String partitionKey,
    String eventType,
    PaymentState paymentState,
    long minorAmount,
    String currency,
    String payload,
    String status,
    int attempts,
    Instant createdAt,
    Instant publishedAt
) {
}
