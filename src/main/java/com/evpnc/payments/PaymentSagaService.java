package com.evpnc.payments;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Service;

/**
 * Orchestrated payment saga (ADR-0011): AUTHORIZED -> CAPTURED | REFUNDED.
 * Uses paymentId as PSP idempotency key and emits ev.payment.payment-state-changed.v1.
 */
@Service
public class PaymentSagaService {

    private static final String PAYMENT_TOPIC = "ev.payment.payment-state-changed.v1";

    public enum PaymentState { AUTHORIZED, CAPTURED, REFUNDED }

    public record PaymentRecord(
        String paymentId,
        String driverRef,
        long minorAmount,
        String currency,
        PaymentState state,
        Instant updatedAt
    ) {
    }

    public record OutboxEvent(
        String topic,
        String partitionKey,
        PaymentState state,
        long minorAmount,
        Instant occurredAt
    ) {
    }

    private final Map<String, PaymentRecord> store = new ConcurrentHashMap<>();
    private final List<OutboxEvent> outbox = new CopyOnWriteArrayList<>();

    public PaymentRecord authorize(String paymentId, String driverRef, long preAuthMinor, String currency) {
        if (paymentId == null || paymentId.isBlank() || preAuthMinor <= 0L) {
            throw new IllegalArgumentException("Invalid payment authorization input");
        }
        return store.computeIfAbsent(paymentId, id -> {
            PaymentRecord rec = new PaymentRecord(
                id,
                driverRef,
                preAuthMinor,
                currency,
                PaymentState.AUTHORIZED,
                Instant.now()
            );
            outbox.add(new OutboxEvent(PAYMENT_TOPIC, id, PaymentState.AUTHORIZED, preAuthMinor, rec.updatedAt()));
            return rec;
        });
    }

    public PaymentRecord captureFromCdr(String paymentId, long finalCdrMinor) {
        PaymentRecord cur = store.get(paymentId);
        if (cur == null) {
            throw new IllegalStateException("Unknown paymentId: " + paymentId);
        }
        if (cur.state() == PaymentState.CAPTURED) {
            return cur;
        }
        if (finalCdrMinor < 0L || finalCdrMinor > cur.minorAmount()) {
            throw new IllegalArgumentException("Capture amount exceeds pre-authorization");
        }
        PaymentRecord updated = new PaymentRecord(
            cur.paymentId(),
            cur.driverRef(),
            finalCdrMinor,
            cur.currency(),
            PaymentState.CAPTURED,
            Instant.now()
        );
        store.put(paymentId, updated);
        outbox.add(
            new OutboxEvent(PAYMENT_TOPIC, paymentId, PaymentState.CAPTURED, finalCdrMinor, updated.updatedAt())
        );
        return updated;
    }

    public PaymentRecord refund(String paymentId) {
        PaymentRecord cur = store.get(paymentId);
        if (cur == null || cur.state() != PaymentState.CAPTURED) {
            throw new IllegalStateException("Only CAPTURED payments can be refunded");
        }
        PaymentRecord updated = new PaymentRecord(
            cur.paymentId(),
            cur.driverRef(),
            cur.minorAmount(),
            cur.currency(),
            PaymentState.REFUNDED,
            Instant.now()
        );
        store.put(paymentId, updated);
        outbox.add(
            new OutboxEvent(PAYMENT_TOPIC, paymentId, PaymentState.REFUNDED, cur.minorAmount(), updated.updatedAt())
        );
        return updated;
    }

    public List<OutboxEvent> outboxSnapshot() {
        return List.copyOf(outbox);
    }
}
