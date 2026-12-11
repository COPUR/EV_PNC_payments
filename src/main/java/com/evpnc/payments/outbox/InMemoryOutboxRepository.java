package com.evpnc.payments.outbox;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe in-memory {@link OutboxRepository} used when {@code DATABASE_URL} is blank. */
public class InMemoryOutboxRepository implements OutboxRepository {
    private final Clock clock;
    private final Map<UUID, OutboxEvent> byId = new LinkedHashMap<>();
    private final Map<UUID, UUID> byEv = new HashMap<>();
    private final AtomicLong seqGen = new AtomicLong(1L);
    public InMemoryOutboxRepository(Clock clock) { this.clock = Objects.requireNonNull(clock); }
    @Override public synchronized boolean insertIdempotent(OutboxEvent e) {
        if (byEv.containsKey(e.eventId())) { return false; }
        UUID id = e.outboxId() != null ? e.outboxId() : UUID.randomUUID();
        long s = e.sequenceNo() > 0 ? e.sequenceNo() : seqGen.getAndIncrement();
        Instant now = e.createdAt() != null ? e.createdAt() : clock.instant();
        String hdr = e.headersJson() != null ? e.headersJson() : "{}";
        Instant nxt = e.nextAttemptAt() != null ? e.nextAttemptAt() : now;
        byId.put(id, new OutboxEvent(id, s, e.producerService(), e.tenantId().trim().toLowerCase(Locale.ROOT),
                e.aggregateType(), e.aggregateId(), Math.max(1L, e.aggregateVersion()), e.driverRef(), e.eventId(),
                e.eventType(), e.topic(), e.partitionKey(), e.payloadJson(), hdr, e.correlationId(), e.traceparent(),
                OutboxStatus.PENDING, null, null, null, null, 0, Math.max(0, e.maxAttempts()), nxt, null, null, null,
                null, now, now)); byEv.put(e.eventId(), id); return true; }
    @Override public synchronized List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> prods, int batch, Duration lease, String w, String tok) {
        if (batch <= 0 || prods == null || prods.isEmpty()) { return List.of(); }
        String nt = (tenantId == null || tenantId.isBlank()) ? null : tenantId.trim().toLowerCase(Locale.ROOT);
        Set<String> ex = new HashSet<>();
        if (excludedTenants != null) {
            for (String s : excludedTenants) { if (s != null && !s.isBlank()) {
                ex.add(s.trim().toLowerCase(Locale.ROOT)); } } }
        Instant now = clock.instant(); Set<String> ps = new HashSet<>(prods), blk = new HashSet<>();
        List<OutboxEvent> out = new ArrayList<>();
        var sorted = byId.values().stream().sorted(Comparator.comparingLong(OutboxEvent::sequenceNo)).toList();
        for (OutboxEvent r : sorted) { if (!r.status().isUnpublished() || !blk.add(r.topic() + "|" + r.partitionKey())
                    || !ps.contains(r.producerService())) { continue; }
            if ((nt != null && !nt.equals(r.tenantId())) || ex.contains(r.tenantId())) { continue; }
            boolean due = (r.status() == OutboxStatus.PENDING || r.status() == OutboxStatus.FAILED)
                    && (r.nextAttemptAt() == null || !r.nextAttemptAt().isAfter(now));
            boolean exp = r.status() == OutboxStatus.IN_FLIGHT
                    && (r.leaseExpiresAt() == null || !r.leaseExpiresAt().isAfter(now)); if (due || exp) {
                OutboxEvent u = r.transition(r.sequenceNo(), OutboxStatus.IN_FLIGHT, w, tok, now, now.plus(lease),
                        r.attempts() + 1, r.nextAttemptAt(), r.publishedAt(), r.kafkaPartition(), r.kafkaOffset(),
                        r.lastError(), now);
                byId.put(r.outboxId(), u); out.add(u); if (out.size() >= batch) { break; } } }
        return List.copyOf(out); }
    @Override public synchronized boolean markPublished(UUID id, String tok, int part, long off, Instant pubAt) {
        OutboxEvent r = fenced(id, tok); if (r == null) { return false; }
        Instant ts = pubAt != null ? pubAt : clock.instant();
        byId.put(id, r.transition(r.sequenceNo(), OutboxStatus.PUBLISHED, null, null, r.claimedAt(), null,
                r.attempts(), r.nextAttemptAt(), ts, part, off, null, ts)); return true; }
    @Override public synchronized boolean markFailed(UUID id, String tok, String err, Instant nextAt) {
        OutboxEvent r = fenced(id, tok); if (r == null) { return false; }
        Instant now = clock.instant(); boolean dl = r.maxAttempts() > 0 && r.attempts() >= r.maxAttempts();
        Instant nx = nextAt != null ? nextAt
                : now.plusMillis(OutboxSupport.computeBackoffMs(r.attempts(), 500L, 5000L));
        byId.put(id, r.transition(r.sequenceNo(), dl ? OutboxStatus.DEAD_LETTER : OutboxStatus.FAILED, null, null,
                r.claimedAt(), null, r.attempts(), dl ? now : nx, r.publishedAt(), r.kafkaPartition(), r.kafkaOffset(),
                OutboxSupport.sanitizeError(err), now)); return true; }
    @Override public synchronized boolean releaseUnattemptedToPending(UUID id, String tok, Instant nextAt) {
        OutboxEvent r = fenced(id, tok); if (r == null) { return false; } Instant now = clock.instant();
        byId.put(id, r.transition(r.sequenceNo(), OutboxStatus.PENDING, null, null, null, null,
                Math.max(0, r.attempts() - 1), nextAt != null ? nextAt : now, r.publishedAt(),
                r.kafkaPartition(), r.kafkaOffset(), r.lastError(), now)); return true; }
    @Override public synchronized int recoverInterruptedInFlight(List<String> prods, String worker) {
        if (prods == null || prods.isEmpty()) { return 0; }
        Instant now = clock.instant(); Set<String> ps = new HashSet<>(prods); int rec = 0;
        for (var e : byId.entrySet()) { OutboxEvent r = e.getValue();
            if (r.status() == OutboxStatus.IN_FLIGHT && ps.contains(r.producerService()) && (Objects.equals(worker,
                    r.workerId()) || r.leaseExpiresAt() == null || !r.leaseExpiresAt().isAfter(now))) {
                e.setValue(r.transition(r.sequenceNo(), OutboxStatus.PENDING, null, null, r.claimedAt(), null,
                        r.attempts(), now, r.publishedAt(), r.kafkaPartition(), r.kafkaOffset(), r.lastError(), now));
                rec++; } } return rec; }
    @Override public synchronized List<OutboxEvent> findEvents(String t, List<String> prods, String top,
            List<OutboxStatus> st, String aggId, String drv, int limit) {
        String n = t.trim().toLowerCase(Locale.ROOT);
        Set<String> ps = prods == null ? Set.of() : new HashSet<>(prods);
        Set<OutboxStatus> ss = st == null ? Set.of() : new HashSet<>(st);
        return byId.values().stream().filter(e -> matches(e, n, ps, top, ss, aggId, drv))
                .sorted(Comparator.comparingLong(OutboxEvent::sequenceNo)).limit(Math.max(1, Math.min(500, limit)))
                .toList(); }
    @Override public synchronized OutboxStatusSummary getStatusSummary(
            String t, List<String> prods, String aggId, String drv) { String n = t.trim().toLowerCase(Locale.ROOT);
        Set<String> ps = prods == null ? Set.of() : new HashSet<>(prods); long[] c = new long[5];
        byId.values().stream().filter(e -> matches(e, n, ps, null, Set.of(), aggId, drv))
                .forEach(e -> c[e.status().ordinal()]++);
        return new OutboxStatusSummary(c[0], c[1], c[3], c[4], c[2], c[0] + c[1] + c[3]); }
    public synchronized void clear() { byId.clear(); byEv.clear(); seqGen.set(1L); }
    private OutboxEvent fenced(UUID id, String tok) { OutboxEvent r = byId.get(id);
        return (r != null && r.status() == OutboxStatus.IN_FLIGHT && Objects.equals(r.claimToken(), tok)) ? r : null;
    }
    private static boolean matches(OutboxEvent e, String t, Set<String> p, String top,
            Set<OutboxStatus> st, String agg, String drv) {
        return t.equals(e.tenantId()) && (p.isEmpty() || p.contains(e.producerService()))
                && (top == null || top.isBlank() || top.trim().equals(e.topic()))
                && (st.isEmpty() || st.contains(e.status()))
                && (agg == null || agg.isBlank() || agg.trim().equals(e.aggregateId()))
                && (drv == null || drv.isBlank() || drv.trim().equals(e.driverRef())); }
}
