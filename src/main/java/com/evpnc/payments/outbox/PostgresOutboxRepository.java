package com.evpnc.payments.outbox;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

/** Spring-transaction-aware PostgreSQL {@link OutboxRepository} with HoL skip-locked claim and fencing. */
public class PostgresOutboxRepository implements OutboxRepository {
    private static final String COLS = "outbox_id,sequence_no,producer_service,tenant_id,aggregate_type,aggregate_id,"
            + "aggregate_version,driver_ref,event_id,event_type,topic,partition_key,payload_json::text AS payload_json,"
            + "headers_json::text AS headers_json,correlation_id,traceparent,status,worker_id,claim_token,claimed_at,"
            + "lease_expires_at,attempts,max_attempts,next_attempt_at,published_at,kafka_partition,kafka_offset,"
            + "last_error,created_at,updated_at";
    private final DataSource ds;
    private final Clock clock;
    public PostgresOutboxRepository(DataSource ds, Clock clock) {
        this.ds = Objects.requireNonNull(ds); this.clock = Objects.requireNonNull(clock); }
    @Override public boolean insertIdempotent(OutboxEvent e) {
        return exec("INSERT INTO public.payment_outbox_events (outbox_id,producer_service,tenant_id,aggregate_type,"
                + "aggregate_id,aggregate_version,driver_ref,event_id,event_type,topic,partition_key,payload_json,"
                + "headers_json,correlation_id,traceparent,status,attempts,max_attempts,next_attempt_at,created_at,"
                + "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,CAST(? AS jsonb),CAST(? AS jsonb),?,?,?,?,?,?,?,?) "
                + "ON CONFLICT (event_id) DO NOTHING", "Insert failed", e.outboxId(), e.producerService(),
                e.tenantId(), e.aggregateType(), e.aggregateId(), e.aggregateVersion(), e.driverRef(), e.eventId(),
                e.eventType(), e.topic(), e.partitionKey(), e.payloadJson(), e.headersJson(), e.correlationId(),
                e.traceparent(), e.status().name(), e.attempts(), e.maxAttempts(), Timestamp.from(e.nextAttemptAt()),
                Timestamp.from(e.createdAt()), Timestamp.from(e.updatedAt())); }
    @Override public List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> ps, int batch, Duration lease, String w, String tok) {
        if (batch <= 0 || ps == null || ps.isEmpty()) { return List.of(); }
        Instant now = clock.instant(); Timestamp ts = Timestamp.from(now);
        List<Object> args = new ArrayList<>();
        args.add(ts); args.add(ts); args.add(ps.toArray(String[]::new));
        StringBuilder tf = new StringBuilder();
        if (tenantId != null && !tenantId.isBlank()) {
            tf.append(" AND e.tenant_id=?"); args.add(tenantId.trim().toLowerCase(java.util.Locale.ROOT)); }
        if (excludedTenants != null && !excludedTenants.isEmpty()) {
            tf.append(" AND NOT (e.tenant_id=ANY(?))");
            args.add(excludedTenants.stream().map(s -> s.trim().toLowerCase(java.util.Locale.ROOT))
                    .toArray(String[]::new)); }
        args.add(batch); args.add(Objects.requireNonNull(w)); args.add(claimUuid(tok));
        args.add(ts); args.add(Timestamp.from(now.plus(lease))); args.add(ts);
        String sql = "WITH c AS (SELECT e.outbox_id FROM public.payment_outbox_events e WHERE ((e.status IN "
                + "('PENDING','FAILED') AND e.next_attempt_at<=?) OR (e.status='IN_FLIGHT' AND e.lease_expires_at<=?))"
                + " AND e.producer_service=ANY(?)" + tf
                + " AND NOT EXISTS (SELECT 1 FROM public.payment_outbox_events p"
                + " WHERE p.topic=e.topic AND p.partition_key=e.partition_key AND p.status IN "
                + "('PENDING','IN_FLIGHT','FAILED') AND p.sequence_no<e.sequence_no) ORDER BY e.sequence_no ASC "
                + "LIMIT ? FOR UPDATE OF e SKIP LOCKED) UPDATE public.payment_outbox_events t SET status='IN_FLIGHT',"
                + "worker_id=?,claim_token=?,claimed_at=?,lease_expires_at=?,attempts=t.attempts+1,updated_at=? "
                + "FROM c WHERE t.outbox_id=c.outbox_id RETURNING t." + COLS;
        List<OutboxEvent> rows = new ArrayList<>(OutboxSupport.withStatement(ds, sql, "Claim failed",
                PostgresOutboxRepository::readEvents, args.toArray()));
        rows.sort(Comparator.comparingLong(OutboxEvent::sequenceNo)); return List.copyOf(rows); }
    @Override public boolean markPublished(UUID id, String tok, int part, long off, Instant pubAt) {
        Timestamp ts = Timestamp.from(pubAt != null ? pubAt : clock.instant());
        return exec("UPDATE public.payment_outbox_events SET status='PUBLISHED',published_at=?,kafka_partition=?,"
                + "kafka_offset=?,claim_token=NULL,lease_expires_at=NULL,worker_id=NULL,last_error=NULL,updated_at=? "
                + "WHERE outbox_id=? AND claim_token=? AND status='IN_FLIGHT'", "Publish mark failed",
                ts, part, off, ts, Objects.requireNonNull(id), claimUuid(tok)); }
    @Override public boolean markFailed(UUID id, String tok, String err, Instant nextAt) {
        Timestamp ts = Timestamp.from(clock.instant());
        String p = "UPDATE public.payment_outbox_events SET status=CASE WHEN max_attempts>0 AND attempts>=max_attempts"
                + " THEN 'DEAD_LETTER' ELSE 'FAILED' END,next_attempt_at=CASE WHEN max_attempts>0 AND "
                + "attempts>=max_attempts THEN CAST(? AS timestamptz) ELSE ";
        String s = " END,claim_token=NULL,lease_expires_at=NULL,worker_id=NULL,last_error=?,updated_at=? "
                + "WHERE outbox_id=? AND claim_token=? AND status='IN_FLIGHT'";
        String sql = nextAt != null ? p + "CAST(? AS timestamptz)" + s
                : p + "CAST(? AS timestamptz)+(LEAST(5000,500*POWER(2,LEAST(GREATEST(attempts-1,0),4)))"
                        + "*INTERVAL '1 millisecond')" + s;
        return exec(sql, "Fail mark failed", ts, nextAt != null ? Timestamp.from(nextAt) : ts,
                OutboxSupport.sanitizeError(err), ts, Objects.requireNonNull(id), claimUuid(tok)); }
    @Override public boolean releaseUnattemptedToPending(UUID id, String tok, Instant nextAt) {
        Instant now = clock.instant();
        return exec("UPDATE public.payment_outbox_events SET status='PENDING',worker_id=NULL,"
                + "attempts=GREATEST(0,attempts-1),next_attempt_at=?,claim_token=NULL,claimed_at=NULL,"
                + "lease_expires_at=NULL,updated_at=? WHERE outbox_id=? AND claim_token=? AND status='IN_FLIGHT'",
                "Release failed", Timestamp.from(nextAt != null ? nextAt : now), Timestamp.from(now),
                Objects.requireNonNull(id), claimUuid(tok)); }
    @Override public int recoverInterruptedInFlight(List<String> prods, String worker) {
        if (prods == null || prods.isEmpty()) { return 0; } Timestamp ts = Timestamp.from(clock.instant());
        return OutboxSupport.withStatement(ds, "UPDATE public.payment_outbox_events SET status='PENDING',"
                + "worker_id=NULL,claim_token=NULL,lease_expires_at=NULL,next_attempt_at=?,updated_at=? WHERE "
                + "producer_service=ANY(?) AND status='IN_FLIGHT' AND (worker_id=? OR lease_expires_at<=?)",
                "Recover failed", PreparedStatement::executeUpdate, ts, ts, prods.toArray(String[]::new),
                worker == null ? "" : worker, ts); }
    @Override public List<OutboxEvent> findEvents(
            String t, List<String> prods, String top, List<OutboxStatus> st, String agg, String drv, int limit) {
        List<Object> p = new ArrayList<>(); String w = filter(t, prods, top, st, agg, drv, p);
        p.add(Math.max(1, Math.min(limit, 500)));
        return OutboxSupport.withStatement(ds, "SELECT " + COLS + " FROM public.payment_outbox_events WHERE " + w
                + " ORDER BY sequence_no ASC LIMIT ?", "Query failed", PostgresOutboxRepository::readEvents,
                p.toArray()); }
    @Override public OutboxStatusSummary getStatusSummary(String t, List<String> prods, String agg, String drv) {
        List<Object> p = new ArrayList<>(); String w = filter(t, prods, null, null, agg, drv, p);
        return OutboxSupport.withStatement(ds, "SELECT status, COUNT(*) AS cnt FROM public.payment_outbox_events WHERE "
                + w + " GROUP BY status", "Summary failed", ps -> {
                    Map<OutboxStatus, Long> c = new EnumMap<>(OutboxStatus.class);
                    try (ResultSet r = ps.executeQuery()) { while (r.next()) {
                            c.merge(OutboxStatus.valueOf(r.getString("status")), r.getLong("cnt"), Long::sum); } }
                    long pd = c.getOrDefault(OutboxStatus.PENDING, 0L),
                            inf = c.getOrDefault(OutboxStatus.IN_FLIGHT, 0L),
                            fl = c.getOrDefault(OutboxStatus.FAILED, 0L);
                    return new OutboxStatusSummary(pd, inf, fl, c.getOrDefault(OutboxStatus.DEAD_LETTER, 0L),
                            c.getOrDefault(OutboxStatus.PUBLISHED, 0L), pd + inf + fl); }, p.toArray()); }
    private boolean exec(String sql, String ctx, Object... params) {
        return OutboxSupport.withStatement(ds, sql, ctx, ps -> ps.executeUpdate() > 0, params); }
    private static List<OutboxEvent> readEvents(PreparedStatement ps) throws SQLException {
        List<OutboxEvent> rows = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) { while (rs.next()) { rows.add(mapRow(rs)); } }
        return List.copyOf(rows); }
    private static String filter(String t, List<String> prods, String top, List<OutboxStatus> st,
            String agg, String drv, List<Object> p) {
        StringBuilder w = new StringBuilder("tenant_id=?"); p.add(Objects.requireNonNull(t));
        if (prods != null && !prods.isEmpty()) {
            w.append(" AND producer_service=ANY(?)"); p.add(prods.toArray(String[]::new)); }
        if (top != null && !top.isBlank()) { w.append(" AND topic=?"); p.add(top.trim()); }
        if (st != null && !st.isEmpty()) {
            w.append(" AND status=ANY(?)"); p.add(st.stream().map(OutboxStatus::name).toArray(String[]::new)); }
        if (agg != null && !agg.isBlank()) { w.append(" AND aggregate_id=?"); p.add(agg.trim()); }
        if (drv != null && !drv.isBlank()) { w.append(" AND driver_ref=?"); p.add(drv.trim()); } return w.toString();
    }
    private static OutboxEvent mapRow(ResultSet rs) throws SQLException { UUID cl = uuid(rs, "claim_token");
        Object pt = rs.getObject("kafka_partition"), off = rs.getObject("kafka_offset");
        return new OutboxEvent(uuid(rs, "outbox_id"), rs.getLong("sequence_no"), rs.getString("producer_service"),
                rs.getString("tenant_id"), rs.getString("aggregate_type"), rs.getString("aggregate_id"),
                rs.getLong("aggregate_version"), rs.getString("driver_ref"), uuid(rs, "event_id"),
                rs.getString("event_type"), rs.getString("topic"), rs.getString("partition_key"),
                rs.getString("payload_json"), rs.getString("headers_json"), rs.getString("correlation_id"),
                rs.getString("traceparent"), OutboxStatus.valueOf(rs.getString("status")), rs.getString("worker_id"),
                cl != null ? cl.toString() : null, OutboxSupport.toInstant(rs, "claimed_at"),
                OutboxSupport.toInstant(rs, "lease_expires_at"), rs.getInt("attempts"), rs.getInt("max_attempts"),
                OutboxSupport.toInstant(rs, "next_attempt_at"), OutboxSupport.toInstant(rs, "published_at"),
                pt == null ? null : ((Number) pt).intValue(), off == null ? null : ((Number) off).longValue(),
                rs.getString("last_error"), OutboxSupport.toInstant(rs, "created_at"),
                OutboxSupport.toInstant(rs, "updated_at")); }
    private static UUID uuid(ResultSet rs, String col) throws SQLException { Object v = rs.getObject(col);
        return v == null ? null : (v instanceof UUID u ? u : UUID.fromString(String.valueOf(v).trim())); }
    private static UUID claimUuid(String tok) {
        Objects.requireNonNull(tok, "claimToken"); try { return UUID.fromString(tok.trim()); }
        catch (IllegalArgumentException ex) { return OutboxSupport.deterministicUuidV8("claim|" + tok); } }
}
