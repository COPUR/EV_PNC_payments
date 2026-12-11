package com.evpnc.payments.outbox;

import java.util.Optional;
import java.util.UUID;

/** Port for publishing payment outbox events to Kafka and reconciling prior broker commits. */
public interface OutboxPublisher {
    PublishReceipt publish(OutboxRepository.OutboxEvent event);
    Optional<PublishReceipt> findPublishedEvent(String topic, String partitionKey, UUID eventId);
    void resetSession();
    record PublishReceipt(int partition, long offset) { }
    class OutboxPublishException extends RuntimeException { private final boolean brokerRetriable;
        public OutboxPublishException(String msg, boolean retriable) { super(msg); this.brokerRetriable = retriable; }
        public OutboxPublishException(String msg, Throwable cause, boolean retriable) {
            super(msg, cause); this.brokerRetriable = retriable; }
        public boolean isBrokerRetriable() { return brokerRetriable; } }
}
