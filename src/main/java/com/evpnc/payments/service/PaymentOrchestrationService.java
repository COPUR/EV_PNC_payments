package com.evpnc.payments.service;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos;
import com.evpnc.payments.api.PaymentDtos.PaymentState;
import com.evpnc.payments.client.PaymentIntegrationClients;
import com.evpnc.payments.outbox.OutboxRepository;
import com.evpnc.payments.outbox.OutboxSupport;
import com.evpnc.payments.psp.PaymentProviderPort;
import com.evpnc.payments.store.PaymentRepository;
import com.evpnc.payments.store.PaymentRepository.PaymentAuthRecord;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

/** Core payment saga orchestration coordinating consent, PSP, daily spend cap, outbox, and invoicing. */
public class PaymentOrchestrationService {
    private static final Logger log = LoggerFactory.getLogger(PaymentOrchestrationService.class);
    private static final Pattern TENANT_P = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
    private static final Pattern REF_P = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");
    private static final Pattern CUR_P = Pattern.compile("^[A-Z]{3}$");
    private final PaymentRepository payRepo;
    private final OutboxRepository outRepo;
    private final PaymentProviderPort psp;
    private final PaymentIntegrationClients clients;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final TransactionTemplate tx;
    private final String topic;
    private final long defaultCap, retryBackoffMs;
    private final ZoneId spendZone;
    private final int maxAttempts, outboxMax;
    private final ConcurrentHashMap<String, ReentrantLock> driverLocks = new ConcurrentHashMap<>();
    public PaymentOrchestrationService(PaymentRepository pr, OutboxRepository or, PaymentProviderPort psp,
            PaymentIntegrationClients cl, ObjectMapper om, Clock clk, PlatformTransactionManager txMgr,
            String top, long cap, String tz, int maxAtt, long backMs, int outMax) {
        this.payRepo = Objects.requireNonNull(pr); this.outRepo = Objects.requireNonNull(or);
        this.psp = Objects.requireNonNull(psp); this.clients = Objects.requireNonNull(cl);
        this.mapper = Objects.requireNonNull(om); this.clock = Objects.requireNonNull(clk);
        this.tx = txMgr != null ? new TransactionTemplate(txMgr) : null;
        this.topic = (top == null || top.isBlank()) ? "ev.payment.payment-state-changed.v1" : top.trim();
        this.defaultCap = Math.max(0L, cap); this.outboxMax = Math.max(0, outMax);
        this.spendZone = ZoneId.of((tz == null || tz.isBlank()) ? "Europe/Istanbul" : tz.trim());
        this.maxAttempts = Math.max(1, Math.min(maxAtt, 5));
        this.retryBackoffMs = Math.max(0L, Math.min(backMs, 200L)); }
    public AuthorizeResult authorize(String tenantId, String idemHdr, String corrHdr, String trace,
            String authHdr, PaymentDtos.AuthorizePaymentRequest req) { String tenant = normTenant(tenantId);
        if (req == null) { throw PaymentApiException.bad("REQUEST_BODY_MISSING", "Body required"); }
        String drv = reqBlank(req.driverRef(), "driverRef"), emaid = reqBlank(req.emaid(), "emaid");
        String cur = normCur(req.currency()); String payId = (req.paymentId() == null || req.paymentId().isBlank())
                ? "pay_" + UUID.randomUUID() : reqPat(req.paymentId().trim(), REF_P, "paymentId");
        String idem = (idemHdr != null && !idemHdr.isBlank()) ? idemHdr.trim() : payId;
        var fastReplay = findAuthorizeReplay(tenant, idem, payId, drv, emaid, cur, req);
        if (fastReplay.isPresent()) { return fastReplay.get(); }
        String corr = (corrHdr == null || corrHdr.isBlank()) ? "corr-" + UUID.randomUUID() : corrHdr.trim();
        if (!clients.isConsentAllowed(tenant, drv, req.hubId(), req.purposeCode(), authHdr, corr, trace)) {
            throw new PaymentApiException(HttpStatus.FORBIDDEN, "CONSENT_DENIED", "Consent denied", "BLOCKED"); }
        if (req.dailyCapMinor() != null && (req.dailyCapMinor() < 0L || req.dailyCapMinor() > defaultCap)) {
            throw PaymentApiException.bad("INVALID_DAILY_CAP", "0 <= dailyCapMinor <= server cap"); }
        long cap = req.dailyCapMinor() == null ? defaultCap : req.dailyCapMinor();
        LocalDate today = LocalDate.now(clock.withZone(spendZone));
        return withDriverLock(tenant, drv, () -> {
            var lockedReplay = findAuthorizeReplay(tenant, idem, payId, drv, emaid, cur, req);
            if (lockedReplay.isPresent()) { return lockedReplay.get(); }
            long spent = payRepo.getSpentToday(tenant, drv, today, cur);
            long preAuth = req.preAuthMinor() == null ? Math.max(0L, cap - spent) : req.preAuthMinor();
            if (req.preAuthMinor() != null && preAuth <= 0L) {
                throw PaymentApiException.bad("INVALID_PREAUTH", ">0"); }
            if (preAuth <= 0L || PaymentRepository.exceedsCap(spent, preAuth, cap)) {
                throw new PaymentApiException(
                        HttpStatus.UNPROCESSABLE_ENTITY, "SPEND_CAP_EXCEEDED", "Cap", "BLOCKED"); }
            String ctr = (req.contractId() == null || req.contractId().isBlank())
                    ? "ctr-" + drv : req.contractId().trim();
            psp.preAuthorize(new PaymentProviderPort.PreAuthCommand(tenant, payId, drv, preAuth, cur));
            try {
                Instant now = clock.instant();
                return new AuthorizeResult(toResp(inTx(() -> {
                    payRepo.verifySpendCapacity(tenant, drv, today, cur, preAuth, cap);
                    var rec = new PaymentAuthRecord(tenant, payId, drv, ctr, emaid, preAuth, null, cur, null, 0,
                            PaymentState.AUTHORIZED, idem, null, 1L, now, now);
                    payRepo.insertAuthorization(rec); enqueueEvent(rec, preAuth, corr, trace, now); return rec;
                }), "ACCEPTED", false), true);
            } catch (RuntimeException ex) {
                if (ex instanceof PaymentApiException pae && ("PAYMENT_ALREADY_EXISTS".equals(pae.code())
                        || "UNIQUE_CONFLICT".equals(pae.code()))) {
                    var dupReplay = findAuthorizeReplay(tenant, idem, payId, drv, emaid, cur, req);
                    if (dupReplay.isPresent()) { return dupReplay.get(); }
                    throw ex;
                }
                try { psp.release(new PaymentProviderPort.ReleaseCommand(tenant, payId, payId, preAuth, cur)); }
                catch (RuntimeException relEx) { log.error("PreAuth release compensation failed payId={}: {}",
                        payId, relEx.getMessage()); }
                throw ex;
            }
        }); }
    private Optional<AuthorizeResult> findAuthorizeReplay(String tenant, String idem, String payId, String drv,
            String emaid, String cur, PaymentDtos.AuthorizePaymentRequest req) {
        var replay = payRepo.findByIdempotencyKey(tenant, idem).or(() -> payRepo.findByPaymentId(tenant, payId));
        if (replay.isEmpty()) { return Optional.empty(); }
        var ex = replay.get();
        if (!ex.driverRef().equals(drv) || !ex.emaid().equals(emaid) || !ex.currency().equals(cur)
                || (req.preAuthMinor() != null && ex.preAuthMinor() != req.preAuthMinor())) {
            throw err(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT", "Conflicting authorize"); }
        return Optional.of(new AuthorizeResult(toResp(ex, "ACCEPTED", true), false)); }
    public PaymentDtos.PaymentResponse captureCdr(String tenantId, String corrHdr, String trace,
            String authHdr, PaymentDtos.CaptureCdrRequest req) { String tenant = normTenant(tenantId);
        if (req == null) { throw PaymentApiException.bad("REQUEST_BODY_MISSING", "Body required"); }
        String payId = reqPat(reqBlank(req.paymentId(), "paymentId"), REF_P, "paymentId");
        String cdrId = reqPat(reqBlank(req.cdrId(), "cdrId"), REF_P, "cdrId");
        if (req.finalMinor() == null || req.finalMinor() <= 0L) {
            throw PaymentApiException.bad("INVALID_AMT", ">0"); }
        long finalMinor = req.finalMinor(); String cur = normCur(req.currency());
        PaymentDtos.FaultMode mode = PaymentDtos.FaultMode.parse(req.faultMode()); psp.assertFaultModeAllowed(mode);
        var byCdr = payRepo.findByCdrId(tenant, cdrId);
        if (byCdr.isPresent() && !byCdr.get().paymentId().equals(payId)) {
            throw err(HttpStatus.CONFLICT, "CDR_CONFLICT", "cdrId bound"); }
        PaymentAuthRecord initial = payRepo.findByPaymentId(tenant, payId).orElseThrow(
                () -> err(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "Unknown: " + payId));
        if (req.driverRef() != null && !req.driverRef().isBlank()
                && !initial.driverRef().equals(req.driverRef().trim())) {
            throw err(HttpStatus.CONFLICT, "DRIVER_MISMATCH", "driverRef"); }
        if (req.currency() != null && !req.currency().isBlank() && !initial.currency().equals(cur)) {
            throw err(HttpStatus.CONFLICT, "CURRENCY_MISMATCH", "currency"); }
        String corr = (corrHdr == null || corrHdr.isBlank()) ? "corr-" + UUID.randomUUID() : corrHdr.trim();
        long kwh = req.kwhMillis() != null ? Math.max(0L, req.kwhMillis()) : (req.energyKwh() != null
                ? Math.max(0L, req.energyKwh().multiply(BigDecimal.valueOf(1000L))
                        .setScale(0, RoundingMode.HALF_UP).longValue()) : 0L);
        return withDriverLock(tenant, initial.driverRef(), () -> {
            PaymentAuthRecord r = payRepo.findByPaymentId(tenant, payId).orElseThrow(
                    () -> err(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "Unknown: " + payId));
            if (r.state() == PaymentState.CAPTURED || r.state() == PaymentState.RELEASED) {
                if (!cdrId.equals(r.cdrId()) || (r.state() != PaymentState.RELEASED
                        && (r.capturedMinor() == null || r.capturedMinor() != finalMinor))) {
                    throw err(HttpStatus.CONFLICT, "CAPTURE_CONFLICT", "Conflicting CDR replay"); }
                PaymentAuthRecord out = r;
                if (r.state() == PaymentState.CAPTURED && (r.invoiceId() == null || r.invoiceId().isBlank())) {
                    String invId = clients.notifyPaymentCaptured(tenant, r.paymentId(), cdrId, r.driverRef(), kwh,
                            finalMinor, r.currency(), r.updatedAt(), authHdr, corr, trace).orElse(null);
                    if (invId != null) { Instant invTs = clock.instant();
                        payRepo.updateInvoiceId(tenant, r.paymentId(), invId, invTs);
                        out = r.withState(r.capturedMinor(), r.cdrId(), r.pspAttemptCount(), r.state(),
                                invId, r.version(), invTs); } }
                return toResp(out, "ACCEPTED", true); }
            if (r.state() != PaymentState.AUTHORIZED && r.state() != PaymentState.CAPTURE_PENDING_RETRY) {
                throw err(HttpStatus.CONFLICT, "INVALID_PAYMENT_STATE", "State: " + r.state()); }
            if (r.cdrId() != null && !r.cdrId().equals(cdrId)) {
                throw err(HttpStatus.CONFLICT, "CDR_CONFLICT", "Bound to another cdrId"); }
            if (finalMinor > r.preAuthMinor()) {
                throw err(HttpStatus.UNPROCESSABLE_ENTITY, "CAPTURE_EXCEEDS_PREAUTH", "> preAuthMinor"); }
            if (r.state() == PaymentState.CAPTURE_PENDING_RETRY) {
                boolean mismatch = payRepo.findAttempts(tenant, payId).stream()
                        .filter(a -> cdrId.equals(a.cdrId()) && a.requestedMinor() != finalMinor)
                        .findAny().isPresent();
                if (mismatch) { throw err(HttpStatus.CONFLICT, "CAPTURE_AMOUNT_MISMATCH",
                        "Retry finalMinor must match prior attempt"); } }
            return executeRetry(tenant, r, cdrId, finalMinor, mode, kwh,
                    LocalDate.now(clock.withZone(spendZone)), tenant + ":" + payId + ":" + cdrId,
                    corr, trace, authHdr); }); }
    public List<PaymentDtos.PaymentResponse> listPayments(String t, String drv, String cdr) {
        return payRepo.findPayments(normTenant(t), drv, cdr).stream().map(r -> toResp(r, "ACCEPTED", false)).toList();
    }
    public PaymentDtos.PaymentResponse getPayment(String t, String id) {
        String ten = normTenant(t), v = reqPat(reqBlank(id, "paymentId"), REF_P, "paymentId");
        return toResp(payRepo.findByPaymentId(ten, v).orElseThrow(
                () -> err(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "Unknown: " + v)), "ACCEPTED", false); }
    public PaymentDtos.DriverSpendResponse getDriverSpend(String t, String drvRef, LocalDate date) {
        return getDriverSpend(t, drvRef, date, null); }
    public PaymentDtos.DriverSpendResponse getDriverSpend(String t, String drvRef, LocalDate date, String currency) {
        String ten = normTenant(t), drv = reqBlank(drvRef, "driverRef"), cur = normCur(currency);
        LocalDate d = date != null ? date : LocalDate.now(clock.withZone(spendZone));
        var s = payRepo.getDailySpend(ten, drv, d, cur, defaultCap);
        return new PaymentDtos.DriverSpendResponse(ten, drv, d, s.spentMinor(), s.dailyCapMinor(),
                Math.max(0L, s.dailyCapMinor() - s.spentMinor()), s.currency()); }
    private PaymentDtos.PaymentResponse executeRetry(String t, PaymentAuthRecord cur, String cdrId, long finalMinor,
            PaymentDtos.FaultMode mode, long kwh, LocalDate date, String key, String corr, String tr, String auth) {
        for (int attempt = 1; attempt <= maxAttempts; attempt++) { try {
                PaymentAuthRecord exp = cur;
                inTx(() -> { payRepo.verifySpendCapacity(t, exp.driverRef(), date, exp.currency(),
                        finalMinor, defaultCap); return null; });
                psp.capture(new PaymentProviderPort.CaptureCommand(
                        t, exp.paymentId(), cdrId, finalMinor, exp.currency(), key, mode));
                Instant capAt = clock.instant(); PaymentAuthRecord cap; try {
                    cap = inTx(() -> {
                        var u = payRepo.commitCapture(t, exp.paymentId(), cdrId, exp.version(), finalMinor,
                                exp.currency(), key, date, defaultCap, capAt);
                        enqueueEvent(u, finalMinor, corr, tr, capAt); return u; });
                } catch (RuntimeException dbEx) {
                    try { psp.release(new PaymentProviderPort.ReleaseCommand(
                            t, exp.paymentId(), cdrId, finalMinor, exp.currency())); }
                    catch (RuntimeException relEx) { log.error("Capture release compensation failed payId={}: {}",
                            exp.paymentId(), relEx.getMessage()); }
                    throw dbEx;
                }
                String invId = clients.notifyPaymentCaptured(t, cap.paymentId(), cdrId, cap.driverRef(), kwh,
                        finalMinor, cap.currency(), capAt, auth, corr, tr).orElse(null); if (invId != null) {
                    Instant invTs = clock.instant(); payRepo.updateInvoiceId(t, cap.paymentId(), invId, invTs);
                    cap = cap.withState(cap.capturedMinor(), cap.cdrId(), cap.pspAttemptCount(), cap.state(),
                            invId, cap.version(), invTs); } return toResp(cap, "ACCEPTED", false);
            } catch (PaymentProviderPort.PspTimeoutException ex) {
                Instant now = clock.instant(); PaymentAuthRecord exp = cur;
                cur = inTx(() -> payRepo.recordCaptureTimeout(t, exp.paymentId(), cdrId, exp.version(),
                        finalMinor, exp.currency(), key, now));
                if (attempt >= maxAttempts) { throw err(HttpStatus.GATEWAY_TIMEOUT, "PSP_TIMEOUT", "PSP timed out"); }
                if (retryBackoffMs > 0L) { try { Thread.sleep(retryBackoffMs); } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw err(HttpStatus.GATEWAY_TIMEOUT, "PSP_RETRY_INTERRUPTED", "Aborted"); } }
            } catch (PaymentProviderPort.PspDeclinedException ex) {
                psp.release(new PaymentProviderPort.ReleaseCommand(
                        t, cur.paymentId(), cdrId, cur.preAuthMinor(), cur.currency()));
                Instant relAt = clock.instant(); PaymentAuthRecord exp = cur; return toResp(inTx(() -> {
                    var u = payRepo.commitRelease(t, exp.paymentId(), cdrId, exp.version(), finalMinor,
                            exp.currency(), key, relAt); enqueueEvent(u, 0L, corr, tr, relAt); return u;
                }), "DECLINED", false); } }
        throw err(HttpStatus.GATEWAY_TIMEOUT, "PSP_TIMEOUT", "PSP retries exhausted"); }
    private void enqueueEvent(PaymentAuthRecord r, long amt, String corr, String trace, Instant now) {
        UUID eid = OutboxSupport.forPaymentStateChanged(r.tenantId(), r.paymentId(), r.version(), r.state().name());
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("eventId", eid.toString()); p.put("eventType", "PaymentStateChanged"); p.put("eventVersion", 1);
        p.put("occurredAt", now.toString()); p.put("tenantId", r.tenantId()); p.put("paymentId", r.paymentId());
        p.put("driverRef", r.driverRef()); p.put("contractId", r.contractId()); p.put("cdrId", r.cdrId());
        p.put("state", r.state().name()); p.put("preAuthMinor", r.preAuthMinor()); p.put("amountMinor", amt);
        p.put("capturedMinor", r.capturedMinor()); p.put("currency", r.currency());
        p.put("version", r.version()); p.put("correlationId", corr);
        OutboxSupport.enqueuePaymentEvent(outRepo, mapper, r.tenantId(), r.paymentId(), r.version(), r.driverRef(), eid,
                "PaymentStateChanged", topic, OutboxSupport.paymentPartitionKey(r.tenantId(), r.paymentId()),
                p, corr, trace, outboxMax, now); }
    private PaymentDtos.PaymentResponse toResp(PaymentAuthRecord r, String decision, boolean replay) {
        String dec = r.state() == PaymentState.RELEASED ? "DECLINED" : decision;
        List<PaymentDtos.CaptureAttemptView> atts = payRepo.findAttempts(r.tenantId(), r.paymentId()).stream()
                .map(a -> new PaymentDtos.CaptureAttemptView(a.attemptNo(), a.requestedMinor(), a.capturedMinor(),
                        a.currency(), a.pspStatus(), a.idempotencyKey(), a.createdAt())).toList();
        return new PaymentDtos.PaymentResponse(r.paymentId(), r.tenantId(), r.driverRef(), r.contractId(), r.emaid(),
                r.cdrId(), r.preAuthMinor(), r.capturedMinor(), r.currency(), r.state(), dec,
                r.pspAttemptCount(), atts, r.invoiceId(), replay, r.version(), r.createdAt(), r.updatedAt()); }
    public static String normTenant(String t) {
        if (t == null || t.isBlank()) { throw PaymentApiException.bad("TENANT_HEADER_BLANK", "X-Tenant-Id required"); }
        String s = t.trim();
        if (!TENANT_P.matcher(s).matches()) { throw PaymentApiException.bad("INVALID_TENANT_ID", "Bad tenant"); }
        return s.toLowerCase(Locale.ROOT); }
    private <T> T inTx(Supplier<T> a) { return tx == null ? a.get() : tx.execute(s -> a.get()); }
    private <T> T withDriverLock(String tenant, String drv, Supplier<T> action) {
        ReentrantLock dl = driverLocks.computeIfAbsent(tenant + "|" + drv, ignored -> new ReentrantLock());
        dl.lock(); try { return action.get(); } finally { dl.unlock(); } }
    private static PaymentApiException err(HttpStatus s, String c, String m) {
        return new PaymentApiException(s, c, m); }
    private static String normCur(String raw) { String c = (raw == null || raw.isBlank()) ? "TRY" : raw.trim();
        if (!CUR_P.matcher(c).matches()) { throw PaymentApiException.bad("INVALID_CURRENCY", "Bad currency"); }
        return c; }
    private static String reqBlank(String raw, String f) {
        if (raw == null || raw.isBlank()) { throw PaymentApiException.bad("MISSING_FIELD", f + " blank"); }
        return raw.trim(); }
    private static String reqPat(String v, Pattern p, String f) {
        if (!p.matcher(v).matches()) { throw PaymentApiException.bad("INVALID_FIELD", f + " invalid"); } return v; }
    public record AuthorizeResult(PaymentDtos.PaymentResponse response, boolean created) { }
}
