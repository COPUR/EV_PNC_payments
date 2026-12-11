package com.evpnc.payments.store;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos.PaymentState;
import com.evpnc.payments.outbox.OutboxSupport;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.http.HttpStatus;

/** Spring-transaction-aware PostgreSQL {@link PaymentRepository} using {@link OutboxSupport#withStatement}. */
public class PostgresPaymentRepository implements PaymentRepository {
    private static final String COLS = "tenant_id,payment_id,driver_ref,contract_id,emaid,pre_auth_minor,"
            + "captured_minor,currency,cdr_id,psp_attempt_count,state,idempotency_key,invoice_id,version,"
            + "created_at,updated_at";
    private final DataSource ds;
    public PostgresPaymentRepository(DataSource ds) { this.ds = Objects.requireNonNull(ds); }
    @Override public Optional<PaymentAuthRecord> findByPaymentId(String t, String id) {
        return findAuth("payment_id=?", t, id); }
    @Override public Optional<PaymentAuthRecord> findByIdempotencyKey(String t, String k) {
        return findAuth("idempotency_key=?", t, k); }
    @Override public Optional<PaymentAuthRecord> findByCdrId(String t, String cdr) {
        return findAuth("cdr_id=?", t, cdr); }
    @Override public List<PaymentAuthRecord> findPayments(String t, String drv, String cdr) {
        List<Object> p = new ArrayList<>(List.of(t));
        StringBuilder s = new StringBuilder("SELECT " + COLS + " FROM public.payment_authorizations WHERE tenant_id=?");
        if (drv != null && !drv.isBlank()) { s.append(" AND driver_ref=?"); p.add(drv.trim()); }
        if (cdr != null && !cdr.isBlank()) { s.append(" AND cdr_id=?"); p.add(cdr.trim()); }
        return OutboxSupport.withStatement(ds, s + " ORDER BY created_at DESC", "Query failed", ps -> {
            List<PaymentAuthRecord> rows = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) { while (rs.next()) { rows.add(mapAuth(rs)); } }
            return List.copyOf(rows); }, p.toArray()); }
    @Override public List<PaymentCaptureRecord> findAttempts(String t, String id) {
        return OutboxSupport.withStatement(ds, "SELECT capture_id,tenant_id,payment_id,cdr_id,attempt_no,"
                + "requested_minor,captured_minor,currency,psp_status,idempotency_key,created_at "
                + "FROM public.payment_captures WHERE tenant_id=? AND payment_id=? ORDER BY attempt_no ASC",
                "Attempts failed", ps -> { List<PaymentCaptureRecord> rows = new ArrayList<>();
                    try (ResultSet rs = ps.executeQuery()) { while (rs.next()) { rows.add(mapCap(rs)); } }
                    return List.copyOf(rows); }, t, id); }
    @Override public DailySpendRecord getDailySpend(String t, String drv, LocalDate d, String cur, long defCap) {
        return OutboxSupport.withStatement(ds, "SELECT spent_minor,daily_cap_minor,updated_at "
                + "FROM public.driver_daily_spend WHERE tenant_id=? AND driver_ref=? AND spend_date=? AND currency=?",
                "Spend failed", ps -> { try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? new DailySpendRecord(t, drv, d, cur, rs.getLong("spent_minor"),
                                rs.getLong("daily_cap_minor"), OutboxSupport.toInstant(rs, "updated_at"))
                                : new DailySpendRecord(t, drv, d, cur, 0L, defCap, null); } },
                t, drv, Date.valueOf(d), cur); }
    @Override public void verifySpendCapacity(
            String t, String drv, LocalDate d, String cur, long addMinor, long capMinor) {
        lockAndCheckSpend(t, drv, Date.valueOf(d), cur, addMinor, capMinor, Timestamp.from(Instant.now())); }
    @Override public PaymentAuthRecord insertAuthorization(PaymentAuthRecord r) {
        exec("INSERT INTO public.payment_authorizations (" + COLS + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                "Insert auth failed", r.tenantId(), r.paymentId(), r.driverRef(), r.contractId(), r.emaid(),
                r.preAuthMinor(), r.capturedMinor(), r.currency(), r.cdrId(), r.pspAttemptCount(), r.state().name(),
                r.idempotencyKey(), r.invoiceId(), r.version(), Timestamp.from(r.createdAt()),
                Timestamp.from(r.updatedAt())); return r; }
    @Override public PaymentAuthRecord recordCaptureTimeout(String t, String id, String cdr, long ver, long req,
            String cur, String idem, Instant now) {
        return apply(lockAuth(t, id, cdr, ver), cdr, PaymentState.CAPTURE_PENDING_RETRY, req, null, cur,
                "TIMEOUT", idem, now); }
    @Override public PaymentAuthRecord commitCapture(String t, String id, String cdr, long ver, long finalMinor,
            String cur, String idem, LocalDate date, long capMinor, Instant now) {
        PaymentAuthRecord locked = lockAuth(t, id, cdr, ver);
        if (finalMinor <= 0 || finalMinor > locked.preAuthMinor()) {
            throw new PaymentApiException(HttpStatus.UNPROCESSABLE_ENTITY, "CAPTURE_EXCEEDS_PREAUTH", "> preAuth"); }
        Timestamp ts = Timestamp.from(now); Date d = Date.valueOf(date);
        lockAndCheckSpend(t, locked.driverRef(), d, cur, finalMinor, capMinor, ts);
        exec("UPDATE public.driver_daily_spend SET spent_minor=spent_minor+?,updated_at=? WHERE tenant_id=? "
                + "AND driver_ref=? AND spend_date=? AND currency=?", "Add spend failed",
                finalMinor, ts, t, locked.driverRef(), d, cur);
        return apply(locked, cdr, PaymentState.CAPTURED, finalMinor, finalMinor, cur, "CAPTURED", idem, now); }
    private void lockAndCheckSpend(
            String t, String drv, Date d, String cur, long addMinor, long capMinor, Timestamp ts) {
        exec("INSERT INTO public.driver_daily_spend (tenant_id,driver_ref,spend_date,currency,spent_minor,"
                + "daily_cap_minor,updated_at) VALUES (?,?,?,?,0,?,?) "
                + "ON CONFLICT (tenant_id,driver_ref,spend_date,currency) DO NOTHING",
                "Init spend failed", t, drv, d, cur, capMinor, ts);
        long[] sp = OutboxSupport.withStatement(ds, "SELECT spent_minor,daily_cap_minor FROM public.driver_daily_spend"
                + " WHERE tenant_id=? AND driver_ref=? AND spend_date=? AND currency=? FOR UPDATE",
                "Lock spend failed", ps -> { try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) { throw new IllegalStateException("Spend row missing"); }
                        return new long[] {rs.getLong("spent_minor"), rs.getLong("daily_cap_minor")}; } },
                t, drv, d, cur);
        if (PaymentRepository.exceedsCap(sp[0], addMinor, Math.min(sp[1], capMinor))) {
            throw new PaymentApiException(HttpStatus.UNPROCESSABLE_ENTITY, "SPEND_CAP_EXCEEDED", "Cap", "BLOCKED"); } }
    @Override public PaymentAuthRecord commitRelease(String t, String id, String cdr, long ver, long req, String cur,
            String idem, Instant now) {
        return apply(lockAuth(t, id, cdr, ver), cdr, PaymentState.RELEASED, req, 0L, cur, "RELEASED", idem, now); }
    @Override public void updateInvoiceId(String t, String id, String inv, Instant now) {
        if (inv != null && !inv.isBlank()) {
            exec("UPDATE public.payment_authorizations SET invoice_id=?,updated_at=? WHERE tenant_id=? AND "
                    + "payment_id=?", "Invoice update failed", inv, Timestamp.from(now), t, id); } }
    private Optional<PaymentAuthRecord> findAuth(String cond, String t, String val) {
        return OutboxSupport.withStatement(ds, "SELECT " + COLS + " FROM public.payment_authorizations WHERE "
                + "tenant_id=? AND " + cond, "Query auth failed", ps -> { try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? Optional.of(mapAuth(rs)) : Optional.empty(); } }, t, val); }
    private PaymentAuthRecord lockAuth(String t, String id, String cdr, long ver) {
        PaymentAuthRecord cur = findAuth("payment_id=? FOR UPDATE", t, id).orElseThrow(() ->
                new PaymentApiException(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "Unknown: " + id));
        if (cur.version() != ver) { throw new PaymentApiException(HttpStatus.CONFLICT, "VERSION_CONFLICT", "CAS"); }
        if (cur.cdrId() != null && !cur.cdrId().equals(cdr)) {
            throw new PaymentApiException(HttpStatus.CONFLICT, "CDR_CONFLICT", "Bound to another cdrId"); }
        return cur; }
    private PaymentAuthRecord apply(PaymentAuthRecord c, String cdr, PaymentState st, long req, Long cap, String cur,
            String pspSt, String idem, Instant now) {
        Timestamp ts = Timestamp.from(now); int att = c.pspAttemptCount() + 1;
        if (exec("UPDATE public.payment_authorizations SET state=?,captured_minor=?,cdr_id=?,psp_attempt_count=?,"
                + "version=version+1,updated_at=? WHERE tenant_id=? AND payment_id=? AND version=?",
                "Update auth failed", st.name(), cap, cdr, att, ts, c.tenantId(), c.paymentId(), c.version()) == 0) {
            throw new PaymentApiException(HttpStatus.CONFLICT, "VERSION_CONFLICT", "CAS mismatch"); }
        exec("INSERT INTO public.payment_captures (capture_id,tenant_id,payment_id,cdr_id,attempt_no,requested_minor,"
                + "captured_minor,currency,psp_status,idempotency_key,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                "Insert cap failed", UUID.randomUUID(), c.tenantId(), c.paymentId(), cdr, att, req, cap, cur,
                pspSt, idem, ts); return c.withState(cap, cdr, att, st, c.invoiceId(), c.version() + 1, now); }
    private int exec(String sql, String err, Object... p) {
        try { return OutboxSupport.withStatement(ds, sql, err, PreparedStatement::executeUpdate, p); }
        catch (IllegalStateException ex) {
            if (ex.getCause() instanceof SQLException sq && "23505".equals(sq.getSQLState())) {
                throw new PaymentApiException(HttpStatus.CONFLICT, "UNIQUE_CONFLICT", "Duplicate key"); } throw ex; }
    }
    private static PaymentAuthRecord mapAuth(ResultSet rs) throws SQLException {
        Object cap = rs.getObject("captured_minor");
        return new PaymentAuthRecord(rs.getString("tenant_id"), rs.getString("payment_id"),
                rs.getString("driver_ref"), rs.getString("contract_id"), rs.getString("emaid"),
                rs.getLong("pre_auth_minor"), cap == null ? null : ((Number) cap).longValue(),
                rs.getString("currency").trim(), rs.getString("cdr_id"), rs.getInt("psp_attempt_count"),
                PaymentState.valueOf(rs.getString("state")), rs.getString("idempotency_key"),
                rs.getString("invoice_id"), rs.getLong("version"),
                OutboxSupport.toInstant(rs, "created_at"), OutboxSupport.toInstant(rs, "updated_at")); }
    private static PaymentCaptureRecord mapCap(ResultSet rs) throws SQLException {
        Object cap = rs.getObject("captured_minor");
        return new PaymentCaptureRecord(rs.getObject("capture_id", UUID.class), rs.getString("tenant_id"),
                rs.getString("payment_id"), rs.getString("cdr_id"), rs.getInt("attempt_no"),
                rs.getLong("requested_minor"), cap == null ? null : ((Number) cap).longValue(),
                rs.getString("currency").trim(), rs.getString("psp_status"), rs.getString("idempotency_key"),
                OutboxSupport.toInstant(rs, "created_at")); }
}
