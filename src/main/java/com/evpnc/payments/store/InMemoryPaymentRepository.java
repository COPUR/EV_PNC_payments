package com.evpnc.payments.store;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos.PaymentState;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpStatus;

/** Thread-safe in-memory {@link PaymentRepository} enforcing Postgres CAS, unique constraints, and spend cap. */
public class InMemoryPaymentRepository implements PaymentRepository {
    private final Map<String, PaymentAuthRecord> byPay = new LinkedHashMap<>();
    private final Map<String, String> byIdem = new HashMap<>(), byCdr = new HashMap<>();
    private final Map<String, List<PaymentCaptureRecord>> attempts = new HashMap<>();
    private final Map<String, DailySpendRecord> spend = new HashMap<>();
    @Override public synchronized Optional<PaymentAuthRecord> findByPaymentId(String t, String id) {
        return Optional.ofNullable(byPay.get(t + "|" + id)); }
    @Override public synchronized Optional<PaymentAuthRecord> findByIdempotencyKey(String t, String ik) {
        String pk = byIdem.get(t + "|" + ik); return pk == null ? Optional.empty() : Optional.ofNullable(byPay.get(pk));
    }
    @Override public synchronized Optional<PaymentAuthRecord> findByCdrId(String t, String cdr) {
        String pk = (cdr == null || cdr.isBlank()) ? null : byCdr.get(t + "|" + cdr);
        return pk == null ? Optional.empty() : Optional.ofNullable(byPay.get(pk)); }
    @Override public synchronized List<PaymentAuthRecord> findPayments(String t, String drv, String cdr) {
        return byPay.values().stream().filter(r -> r.tenantId().equals(t))
                .filter(r -> drv == null || drv.isBlank() || drv.trim().equals(r.driverRef()))
                .filter(r -> cdr == null || cdr.isBlank() || cdr.trim().equals(r.cdrId()))
                .sorted(Comparator.comparing(PaymentAuthRecord::createdAt).reversed()).toList(); }
    @Override public synchronized List<PaymentCaptureRecord> findAttempts(String t, String id) {
        var l = attempts.get(t + "|" + id); return l == null ? List.of() : List.copyOf(l); }
    @Override public synchronized DailySpendRecord getDailySpend(
            String t, String drv, LocalDate d, String cur, long defCap) {
        return spend.getOrDefault(t + "|" + drv + "|" + d + "|" + cur,
                new DailySpendRecord(t, drv, d, cur, 0L, defCap, null)); }
    @Override public synchronized void verifySpendCapacity(
            String t, String drv, LocalDate d, String cur, long addMinor, long capMinor) {
        DailySpendRecord prev = getDailySpend(t, drv, d, cur, capMinor);
        long cap = Math.min(prev.dailyCapMinor(), capMinor);
        if (PaymentRepository.exceedsCap(prev.spentMinor(), addMinor, cap)) {
            throw new PaymentApiException(HttpStatus.UNPROCESSABLE_ENTITY, "SPEND_CAP_EXCEEDED", "Cap", "BLOCKED"); } }
    @Override public synchronized PaymentAuthRecord insertAuthorization(PaymentAuthRecord r) {
        String pk = r.tenantId() + "|" + r.paymentId(), ik = r.tenantId() + "|" + r.idempotencyKey();
        if (byPay.containsKey(pk) || byIdem.containsKey(ik)) {
            throw new PaymentApiException(HttpStatus.CONFLICT, "PAYMENT_ALREADY_EXISTS", "Already exists"); }
        byPay.put(pk, r); byIdem.put(ik, pk); return r; }
    @Override public synchronized PaymentAuthRecord recordCaptureTimeout(String t, String id, String cdr,
            long ver, long reqMinor, String cur, String idem, Instant now) {
        return apply(t, id, cdr, ver, PaymentState.CAPTURE_PENDING_RETRY, reqMinor, null, cur, "TIMEOUT", idem, now);
    }
    @Override public synchronized PaymentAuthRecord commitCapture(String t, String id, String cdr, long ver,
            long finalMinor, String cur, String idem, LocalDate date, long capMinor, Instant now) {
        PaymentAuthRecord locked = require(t + "|" + id, cdr, ver);
        if (finalMinor <= 0 || finalMinor > locked.preAuthMinor()) {
            throw new PaymentApiException(HttpStatus.UNPROCESSABLE_ENTITY, "CAPTURE_EXCEEDS_PREAUTH", "> preAuth"); }
        String skey = t + "|" + locked.driverRef() + "|" + date + "|" + cur; DailySpendRecord prev = spend.getOrDefault(
                skey, new DailySpendRecord(t, locked.driverRef(), date, cur, 0L, capMinor, now));
        long cap = Math.min(prev.dailyCapMinor(), capMinor);
        if (PaymentRepository.exceedsCap(prev.spentMinor(), finalMinor, cap)) {
            throw new PaymentApiException(HttpStatus.UNPROCESSABLE_ENTITY, "SPEND_CAP_EXCEEDED", "Cap", "BLOCKED"); }
        spend.put(skey, new DailySpendRecord(t, locked.driverRef(), date, cur,
                Math.addExact(prev.spentMinor(), finalMinor), cap, now));
        return apply(t, id, cdr, ver, PaymentState.CAPTURED, finalMinor, finalMinor, cur, "CAPTURED", idem, now); }
    @Override public synchronized PaymentAuthRecord commitRelease(String t, String id, String cdr, long ver,
            long reqMinor, String cur, String idem, Instant now) {
        return apply(t, id, cdr, ver, PaymentState.RELEASED, reqMinor, 0L, cur, "RELEASED", idem, now); }
    @Override public synchronized void updateInvoiceId(String t, String id, String inv, Instant now) {
        String pk = t + "|" + id; PaymentAuthRecord c = byPay.get(pk);
        if (c != null && inv != null && !inv.isBlank()) {
            byPay.put(pk, c.withState(c.capturedMinor(), c.cdrId(), c.pspAttemptCount(), c.state(),
                    inv, c.version(), now)); } }
    public synchronized void clear() { byPay.clear(); byIdem.clear(); byCdr.clear(); attempts.clear(); spend.clear(); }
    private PaymentAuthRecord apply(String t, String id, String cdr, long ver, PaymentState st, long req, Long cap,
            String cur, String status, String idem, Instant now) {
        String pk = t + "|" + id; PaymentAuthRecord c = require(pk, cdr, ver); int att = c.pspAttemptCount() + 1;
        PaymentAuthRecord u = c.withState(cap, cdr, att, st, c.invoiceId(), c.version() + 1, now);
        byPay.put(pk, u); byCdr.put(t + "|" + cdr, pk);
        attempts.computeIfAbsent(pk, ignored -> new ArrayList<>()).add(new PaymentCaptureRecord(
                UUID.randomUUID(), t, id, cdr, att, req, cap, cur, status, idem, now)); return u; }
    private PaymentAuthRecord require(String pk, String cdr, long ver) { PaymentAuthRecord c = byPay.get(pk);
        if (c == null) { throw new PaymentApiException(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "Not found"); }
        if (c.version() != ver) { throw new PaymentApiException(HttpStatus.CONFLICT, "VERSION_CONFLICT", "Conflict"); }
        String owner = byCdr.get(c.tenantId() + "|" + cdr);
        if ((owner != null && !owner.equals(pk)) || (c.cdrId() != null && !c.cdrId().equals(cdr))) {
            throw new PaymentApiException(HttpStatus.CONFLICT, "CDR_CONFLICT", "cdrId conflict: " + cdr); } return c;
    }
}
