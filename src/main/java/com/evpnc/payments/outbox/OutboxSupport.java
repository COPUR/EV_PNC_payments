package com.evpnc.payments.outbox;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Shared UUIDv8 derivation, CloudEvents header, traceparent, backoff, and JDBC execution helpers. */
public final class OutboxSupport {
    @FunctionalInterface public interface PsAction<T> { T run(PreparedStatement ps) throws SQLException; }
    public static final String PRODUCER_PAYMENTS = "payments";
    private static final Pattern QP = Pattern.compile("\\?[^\\s]*");
    private static final Pattern UP = Pattern.compile("(https?://)[^\\s/@]+@");
    private static final Pattern TP = Pattern.compile("^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");
    private OutboxSupport() { }
    public static UUID deterministicUuidV8(String input) {
        if (input == null || input.isBlank()) { throw new IllegalArgumentException("blank input"); } try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(input.trim().getBytes(StandardCharsets.UTF_8));
            h[6] = (byte) ((h[6] & 0x0F) | 0x80); h[8] = (byte) ((h[8] & 0x3F) | 0x80);
            return new UUID(ByteBuffer.wrap(h, 0, 8).getLong(), ByteBuffer.wrap(h, 8, 8).getLong());
        } catch (NoSuchAlgorithmException ex) { throw new IllegalStateException("SHA-256 unavailable", ex); } }
    public static UUID forPaymentStateChanged(String t, String payId, long ver, String st) {
        return deterministicUuidV8("ev.payment.payment-state-changed.v1|" + t.trim().toLowerCase(Locale.ROOT)
                + "|" + payId.trim() + "|" + ver + "|" + st.trim().toUpperCase(Locale.ROOT)); }
    public static String paymentPartitionKey(String t, String p) {
        return t.trim().toLowerCase(Locale.ROOT) + ":" + p.trim(); }
    public static String sanitizeError(String err) {
        if (err == null || err.isBlank()) { return "Outbox publish failed"; }
        String s = UP.matcher(QP.matcher(err.replaceAll("[\\r\\n\\t]", " ").trim()).replaceAll("")).replaceAll("$1");
        return s.length() <= 512 ? s : s.substring(0, 512); }
    public static long computeBackoffMs(int att, long retryMs, long maxMs) {
        long b = Math.max(500L, retryMs), c = maxMs > 0L ? Math.min(5000L, Math.max(b, maxMs)) : 5000L;
        return Math.min(c, Math.max(500L, b << Math.min(Math.max(att - 1, 0), 4))); }
    public static String resolveOrGenerateTraceparent(String cand) {
        if (cand != null && !cand.isBlank()) { String n = cand.trim().toLowerCase(Locale.ROOT); var m = TP.matcher(n);
            if (m.matches() && !"00000000000000000000000000000000".equals(m.group(1))
                    && !"0000000000000000".equals(m.group(2))) { return n; } }
        String tid = UUID.randomUUID().toString().replace("-", ""), sid = UUID.randomUUID().toString().replace("-", "");
        return "00-" + tid + "-" + sid.substring(0, 16) + "-01"; }
    public static void applyDefaultCloudEventHeaders(Map<String, String> target, UUID eid, String topic, Instant at,
            String aggId, String trace, String corrId, String tenantId, boolean overwrite) {
        String corr = (corrId != null && !corrId.isBlank()) ? corrId : eid.toString();
        Map<String, String> base = Map.of("ce_specversion", "1.0", "ce_type", topic, "ce_source",
                "urn:evpnc:service:payments", "ce_time", at.toString(), "ce_subject", aggId, "correlationid", corr);
        if (overwrite) { target.putAll(base); } else { base.forEach(target::putIfAbsent); }
        target.put("ce_id", eid.toString()); target.put("traceparent", trace);
        target.put("dataclass", "pseudonymous"); target.put("tenant_id", tenantId.toLowerCase(Locale.ROOT)); }
    public static void enqueuePaymentEvent(OutboxRepository repo, ObjectMapper mapper, String tenant, String payId,
            long ver, String drv, UUID eid, String etype, String top, String key, Map<String, Object> payload,
            String corr, String trace, int maxAtt, Instant at) { if (repo == null) { return; }
        String rt = (trace == null && RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes a)
                ? a.getRequest().getHeader("traceparent") : trace;
        String res = resolveOrGenerateTraceparent(rt); Map<String, String> hdrs = new LinkedHashMap<>();
        applyDefaultCloudEventHeaders(hdrs, eid, top, at, payId, res, corr, tenant, true); try {
            repo.insertIdempotent(OutboxRepository.OutboxEvent.pending(PRODUCER_PAYMENTS, tenant, "PAYMENT", payId,
                    ver, drv, eid, etype, top, key, mapper.writeValueAsString(payload),
                    mapper.writeValueAsString(hdrs), corr, res, maxAtt, at));
        } catch (JacksonException ex) { throw new IllegalStateException("Outbox JSON error", ex); } }
    public static <T> T withStatement(DataSource ds, String sql, String err, PsAction<T> act, Object... params) {
        List<Array> arrays = new ArrayList<>(); Connection conn = DataSourceUtils.getConnection(ds);
        try (PreparedStatement ps = conn.prepareStatement(sql)) { for (int i = 0; i < params.length; i++) {
                if (params[i] instanceof String[] s) {
                    Array arr = conn.createArrayOf("varchar", s); arrays.add(arr); ps.setArray(i + 1, arr);
                } else { ps.setObject(i + 1, params[i]); } } return act.run(ps);
        } catch (SQLException ex) { throw new IllegalStateException(err, ex); } finally {
            for (Array a : arrays) { try { a.free(); } catch (SQLException ignored) { /* best effort */ } }
            DataSourceUtils.releaseConnection(conn, ds); } }
    public static Instant toInstant(ResultSet rs, String col) throws SQLException {
        Timestamp t = rs.getTimestamp(col); return t == null ? null : t.toInstant(); }
}
