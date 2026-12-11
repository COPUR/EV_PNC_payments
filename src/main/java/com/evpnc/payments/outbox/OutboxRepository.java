package com.evpnc.payments.outbox;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/** Persistence port and domain types for transactional payment outbox rows and fenced relay transitions. */
public interface OutboxRepository {
    String PRODUCER_PAYMENTS = "payments";
    enum OutboxStatus { PENDING, IN_FLIGHT, PUBLISHED, FAILED, DEAD_LETTER;
        public boolean isUnpublished() { return this == PENDING || this == IN_FLIGHT || this == FAILED; }
        public static List<OutboxStatus> parseFilter(String raw) {
            if (raw == null || raw.isBlank()) { return List.of(); } List<OutboxStatus> out = new ArrayList<>();
            for (String t : raw.split(",")) { String n = t.trim().toUpperCase(Locale.ROOT);
                if (!n.isEmpty()) { out.add("FAILED_RETRYABLE".equals(n) ? FAILED : valueOf(n)); } }
            return List.copyOf(out); } }
    enum OutboxRelayState { RUNNING, PAUSED, RESTARTING, STOPPED }
    record OutboxEvent(UUID outboxId, long sequenceNo, String producerService, String tenantId, String aggregateType,
            String aggregateId, long aggregateVersion, String driverRef, UUID eventId, String eventType, String topic,
            String partitionKey, @JsonIgnore String payloadJson, @JsonIgnore String headersJson, String correlationId,
            @JsonIgnore String traceparent, OutboxStatus status, @JsonIgnore String workerId,
            @JsonIgnore String claimToken, Instant claimedAt, @JsonIgnore Instant leaseExpiresAt, int attempts,
            int maxAttempts, Instant nextAttemptAt, Instant publishedAt, Integer kafkaPartition, Long kafkaOffset,
            String lastError, Instant createdAt, Instant updatedAt) {
        public static OutboxEvent pending(String pr, String t, String at, String aid, long av, String d, UUID eid,
                String et, String top, String pk, String pay, String hdr, String corr, String tr, int ma, Instant now) {
            return new OutboxEvent(UUID.randomUUID(), 0L, pr, t, at, aid, Math.max(1L, av), d, eid, et, top, pk, pay,
                    hdr, corr, tr, OutboxStatus.PENDING, null, null, null, null, 0, Math.max(0, ma), now, null, null,
                    null, null, now, now); }
        public OutboxEvent transition(long seq, OutboxStatus st, String w, String tok, Instant cl, Instant le,
                int att, Instant next, Instant pub, Integer part, Long off, String err, Instant upd) {
            return new OutboxEvent(outboxId, seq, producerService, tenantId, aggregateType, aggregateId,
                    aggregateVersion, driverRef, eventId, eventType, topic, partitionKey, payloadJson, headersJson,
                    correlationId, traceparent, st, w, tok, cl, le, att, maxAttempts, next, pub, part, off, err,
                    createdAt, upd); } }
    record OutboxStatusSummary(long pendingCount, long inFlightCount, long failedCount, long deadLetterCount,
            long publishedCount, long unpublishedCount) { }
    boolean insertIdempotent(OutboxEvent event);
    default List<OutboxEvent> claimBatch(
            List<String> producers, int batch, Duration lease, String worker, String token) {
        return claimBatch(null, Set.of(), producers, batch, lease, worker, token); }
    List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> producers, int batch, Duration lease, String worker, String token);
    boolean markPublished(UUID outboxId, String claimToken, int partition, long offset, Instant publishedAt);
    boolean markFailed(UUID outboxId, String claimToken, String errorDetail, Instant nextAttemptAt);
    boolean releaseUnattemptedToPending(UUID outboxId, String claimToken, Instant nextAttemptAt);
    int recoverInterruptedInFlight(List<String> producers, String workerId);
    List<OutboxEvent> findEvents(String t, List<String> p, String top, List<OutboxStatus> s, String a, String d, int l);
    OutboxStatusSummary getStatusSummary(String tenantId, List<String> producers, String aggId, String driverRef);
}
