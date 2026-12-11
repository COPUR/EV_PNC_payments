package com.evpnc.payments.outbox;

import com.evpnc.payments.outbox.OutboxRepository.OutboxEvent;
import com.evpnc.payments.outbox.OutboxRepository.OutboxRelayState;
import com.evpnc.payments.outbox.OutboxRepository.OutboxStatus;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

/** Single-flight outbox relay worker with lease recovery, tail deduplication, fail-fast, and restart controls. */
public class OutboxRelayService {
    private static final String SVC = "payments";
    private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);
    private final OutboxRepository repo;
    private final OutboxPublisher pub;
    private final Clock clock;
    private final List<String> producers;
    private final boolean enabled;
    private final long pollMs;
    private final int batchSize;
    private final Duration lease;
    private final long retryMs, maxRetryMs;
    private final String workerId;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicReference<OutboxRelayState> state = new AtomicReference<>(OutboxRelayState.RUNNING);
    private final AtomicLong generation = new AtomicLong(1L);
    private final AtomicBoolean abort = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final Set<String> pausedTenants = ConcurrentHashMap.newKeySet();
    private volatile ScheduledExecutorService scheduler;
    public OutboxRelayService(OutboxRepository r, OutboxPublisher p, Clock c, List<String> pr, boolean en, long pm,
            int bs, int ls, long rm, long mrm) {
        this.repo = Objects.requireNonNull(r); this.pub = Objects.requireNonNull(p);
        this.clock = Objects.requireNonNull(c);
        this.producers = (pr == null || pr.isEmpty()) ? List.of(OutboxSupport.PRODUCER_PAYMENTS) : List.copyOf(pr);
        this.enabled = en; this.pollMs = Math.max(50L, pm);
        this.batchSize = Math.max(1, Math.min(bs, 500)); this.lease = Duration.ofSeconds(Math.max(2, ls));
        this.retryMs = Math.max(0L, rm); this.maxRetryMs = Math.max(this.retryMs, mrm);
        this.workerId = "payments-" + UUID.randomUUID().toString().substring(0, 8); }
    @EventListener(ApplicationReadyEvent.class) public void onApplicationReady() {
        try { repo.recoverInterruptedInFlight(producers, workerId); }
        catch (RuntimeException ex) { log.warn("Startup recovery deferred: {}", ex.getMessage()); }
        if (enabled && scheduler == null && !stopped.get()) { synchronized (this) {
                if (scheduler == null && !stopped.get()) {
                    var ex = Executors.newSingleThreadScheduledExecutor(
                            Thread.ofVirtual().name("con-payments-outbox-relay-", 0).factory());
                    ex.scheduleWithFixedDelay(this::pollOnceSafely, pollMs, pollMs, TimeUnit.MILLISECONDS);
                    this.scheduler = ex; } } } }
    @PreDestroy public void shutdown() {
        stopped.set(true); abort.set(true); state.set(OutboxRelayState.STOPPED);
        ScheduledExecutorService ex = this.scheduler;
        if (ex != null) { ex.shutdown();
            try { if (!ex.awaitTermination(3L, TimeUnit.SECONDS)) { ex.shutdownNow(); } }
            catch (InterruptedException ie) { Thread.currentThread().interrupt(); ex.shutdownNow(); } } }
    public void pollOnceSafely() {
        if (stopped.get() || state.get() != OutboxRelayState.RUNNING || abort.get()) { return; } lock.lock();
        try { if (!stopped.get() && state.get() == OutboxRelayState.RUNNING) { flushLocked(null, null, true); } }
        catch (RuntimeException ex) { log.warn("Poll failed: {}", ex.getMessage()); } finally { lock.unlock(); } }
    public OutboxRelayStatusView pause(String t) {
        lock.lock(); try { if (!stopped.get()) {
                if (t != null) { pausedTenants.add(t); }
                else { abort.set(true); state.set(OutboxRelayState.PAUSED); } }
            return getStatus(t, null, null); } finally { lock.unlock(); } }
    public OutboxRelayStatusView resume(String t) {
        lock.lock(); try { if (t != null) { pausedTenants.remove(t); }
            if (!stopped.get() && pausedTenants.isEmpty()) {
                abort.set(false); state.set(OutboxRelayState.RUNNING); }
            return getStatus(t, null, null); } finally { lock.unlock(); } }
    public OutboxRelayStatusView getStatus(String t, String agg, String drv) {
        var s = repo.getStatusSummary(t, producers, agg, drv);
        return new OutboxRelayStatusView(SVC, t, effectiveState(t).name(), generation.get(), s.pendingCount(),
                s.inFlightCount(), s.failedCount(), s.deadLetterCount(), s.publishedCount(), s.unpublishedCount()); }
    public List<OutboxEvent> findEvents(String t, String top, List<OutboxStatus> st, String a, String d, int lim) {
        return repo.findEvents(t, producers, top, st, a, d, lim); }
    public FlushResult flush(String t, Integer max) { lock.lock(); try { OutboxRelayState cur = effectiveState(t);
            if (stopped.get() || cur == OutboxRelayState.STOPPED || cur == OutboxRelayState.RESTARTING) {
                return new FlushResult(SVC, cur.name(), generation.get(), 0, 0, 0,
                        unpub(t), List.of()); }
            return flushLocked(t, max, false); } finally { lock.unlock(); } }
    public RestartResult restart(String t, boolean flushNow) {
        if (stopped.get()) { return new RestartResult(SVC, OutboxRelayState.STOPPED.name(), generation.get(),
                0, 0, unpub(t), List.of()); }
        abort.set(true); lock.lock(); try {
            if (stopped.get()) { state.set(OutboxRelayState.STOPPED);
                return new RestartResult(SVC, OutboxRelayState.STOPPED.name(), generation.get(),
                        0, 0, unpub(t), List.of()); }
            state.set(OutboxRelayState.RESTARTING); pub.resetSession();
            int rec = repo.recoverInterruptedInFlight(producers, workerId);
            long gen = generation.incrementAndGet();
            if (t != null) { pausedTenants.remove(t); }
            abort.set(false); state.set(OutboxRelayState.RUNNING);
            FlushResult fr = flushNow ? flushLocked(t, null, false)
                    : new FlushResult(SVC, effectiveState(t).name(), gen, 0, 0, 0, unpub(t), List.of());
            return new RestartResult(SVC, effectiveState(t).name(), gen, rec,
                    fr.publishedCount(), fr.unpublishedCount(), fr.events()); } finally { lock.unlock(); } }
    private OutboxRelayState effectiveState(String t) {
        if (stopped.get() || state.get() == OutboxRelayState.STOPPED) { return OutboxRelayState.STOPPED; }
        if (state.get() == OutboxRelayState.RESTARTING) { return OutboxRelayState.RESTARTING; }
        return (t != null && pausedTenants.contains(t)) ? OutboxRelayState.PAUSED : state.get(); }
    private long unpub(String t) {
        return t == null ? 0L : repo.getStatusSummary(t, producers, null, null).unpublishedCount(); }
    private FlushResult flushLocked(String tenant, Integer maxEvents, boolean stopOnPause) {
        boolean capped = maxEvents != null && maxEvents > 0;
        int rem = capped ? Math.min(maxEvents, 500) : Integer.MAX_VALUE, claimedTot = 0, pubTot = 0, failTot = 0;
        List<OutboxEvent> events = new ArrayList<>(); Set<String> blocked = new HashSet<>();
        for (int it = 0; it < (capped ? 10 : 25) && rem > 0 && !shouldAbort(tenant, stopOnPause); it++) {
            Set<String> excluded = tenant == null ? Set.copyOf(pausedTenants) : Set.of();
            String tok = UUID.randomUUID().toString(); List<OutboxEvent> claimed = repo.claimBatch(tenant, excluded,
                    producers, capped ? Math.min(batchSize, rem) : batchSize, lease, workerId, tok);
            if (claimed.isEmpty()) { break; }
            claimedTot += claimed.size(); rem = capped ? rem - claimed.size() : rem; boolean stop = false;
            for (int i = 0; i < claimed.size(); i++) { OutboxEvent r = claimed.get(i);
                if (shouldAbort(tenant, stopOnPause) || (stopOnPause && pausedTenants.contains(r.tenantId()))) {
                    release(claimed, i, tok, clock.instant()); stop = true; break; }
                String key = r.topic() + "|" + r.partitionKey();
                if (blocked.contains(key)) { repo.releaseUnattemptedToPending(r.outboxId(), tok, nextAt(r)); continue; }
                try { var rec = (r.attempts() > 1) ? pub.findPublishedEvent(r.topic(), r.partitionKey(),
                            r.eventId()).orElseGet(() -> pub.publish(r)) : pub.publish(r);
                    Instant pAt = clock.instant();
                    if (repo.markPublished(r.outboxId(), tok, rec.partition(), rec.offset(), pAt)) { pubTot++;
                        if (tenant == null || tenant.equals(r.tenantId())) {
                            events.add(r.transition(r.sequenceNo(), OutboxStatus.PUBLISHED, null, null, r.claimedAt(),
                                    null, r.attempts(), r.nextAttemptAt(), pAt, rec.partition(), rec.offset(),
                                    null, pAt)); } } } catch (RuntimeException ex) {
                    failTot++; Instant now = clock.instant(), next = nextAt(r);
                    String err = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                    repo.markFailed(r.outboxId(), tok, err, next);
                    if (tenant == null || tenant.equals(r.tenantId())) {
                        boolean dl = r.maxAttempts() > 0 && r.attempts() >= r.maxAttempts();
                        events.add(r.transition(r.sequenceNo(), dl ? OutboxStatus.DEAD_LETTER : OutboxStatus.FAILED,
                                null, null, r.claimedAt(), null, r.attempts(), dl ? now : next, r.publishedAt(),
                                r.kafkaPartition(), r.kafkaOffset(), OutboxSupport.sanitizeError(err), now)); }
                    if ((ex instanceof OutboxPublisher.OutboxPublishException ope && ope.isBrokerRetriable())
                            || KafkaOutboxPublisher.isRetriableKafkaThrowable(ex)) {
                        release(claimed, i + 1, tok, next); stop = true; break; } blocked.add(key); } }
            if (stop || failTot > 0 || shouldAbort(tenant, stopOnPause)) { break; } }
        return new FlushResult(SVC, effectiveState(tenant).name(), generation.get(), claimedTot,
                pubTot, failTot, unpub(tenant), List.copyOf(events)); }
    private Instant nextAt(OutboxEvent r) {
        return clock.instant().plusMillis(OutboxSupport.computeBackoffMs(r.attempts(), retryMs, maxRetryMs)); }
    private void release(List<OutboxEvent> rows, int start, String tok, Instant next) {
        for (int j = start; j < rows.size(); j++) {
            repo.releaseUnattemptedToPending(rows.get(j).outboxId(), tok, next); } }
    private boolean shouldAbort(String tenant, boolean stopOnPause) {
        var c = effectiveState(tenant);
        return stopped.get() || c == OutboxRelayState.RESTARTING || c == OutboxRelayState.STOPPED
                || (stopOnPause && (c == OutboxRelayState.PAUSED || abort.get())); }
    public record OutboxRelayStatusView(String service, String tenantId, String relayState, long generation,
            long pendingCount, long inFlightCount, long failedCount, long deadLetterCount,
            long publishedCount, long unpublishedCount) { }
    public record FlushResult(String service, String relayState, long generation, int claimedCount, int publishedCount,
            int failedCount, long unpublishedCount, List<OutboxEvent> events) { }
    public record RestartResult(String service, String relayState, long generation, int recoveredCount,
            int publishedCount, long unpublishedCount, List<OutboxEvent> events) { }
}
