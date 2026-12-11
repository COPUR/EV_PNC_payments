package com.evpnc.payments.store;

import com.evpnc.payments.api.PaymentDtos.PaymentState;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Dual-mode persistence port for payment authorizations, capture attempts, and driver daily spend. */
public interface PaymentRepository {
    Optional<PaymentAuthRecord> findByPaymentId(String tenantId, String paymentId);
    Optional<PaymentAuthRecord> findByIdempotencyKey(String tenantId, String idempotencyKey);
    Optional<PaymentAuthRecord> findByCdrId(String tenantId, String cdrId);
    List<PaymentAuthRecord> findPayments(String tenantId, String driverRef, String cdrId);
    List<PaymentCaptureRecord> findAttempts(String tenantId, String paymentId);
    default DailySpendRecord getDailySpend(String tenantId, String driverRef, LocalDate spendDate, long capMinor) {
        return getDailySpend(tenantId, driverRef, spendDate, "TRY", capMinor); }
    DailySpendRecord getDailySpend(String t, String drv, LocalDate d, String cur, long defaultCapMinor);
    default long getSpentToday(String t, String d, LocalDate dt) { return getSpentToday(t, d, dt, "TRY"); }
    default long getSpentToday(String t, String d, LocalDate dt, String c) {
        return getDailySpend(t, d, dt, c, 0L).spentMinor(); }
    static boolean exceedsCap(long spent, long add, long cap) {
        return spent < 0L || add < 0L || cap < 0L || spent > cap || add > cap - spent; }
    void verifySpendCapacity(String t, String drv, LocalDate d, String cur, long addMinor, long capMinor);
    PaymentAuthRecord insertAuthorization(PaymentAuthRecord record);
    PaymentAuthRecord recordCaptureTimeout(String t, String id, String cdr, long ver, long reqMinor, String cur,
            String idemKey, Instant now);
    PaymentAuthRecord commitCapture(String t, String id, String cdr, long ver, long finalMinor, String cur,
            String idemKey, LocalDate spendDate, long capMinor, Instant now);
    PaymentAuthRecord commitRelease(String t, String id, String cdr, long ver, long reqMinor, String cur,
            String idemKey, Instant now);
    void updateInvoiceId(String tenantId, String paymentId, String invoiceId, Instant now);
    record PaymentAuthRecord(String tenantId, String paymentId, String driverRef, String contractId, String emaid,
            long preAuthMinor, Long capturedMinor, String currency, String cdrId, int pspAttemptCount,
            PaymentState state, String idempotencyKey, String invoiceId, long version,
            Instant createdAt, Instant updatedAt) {
        public PaymentAuthRecord withState(Long cap, String cdr, int att, PaymentState st,
                String inv, long ver, Instant now) {
            return new PaymentAuthRecord(tenantId, paymentId, driverRef, contractId, emaid, preAuthMinor, cap,
                    currency, cdr, att, st, idempotencyKey, inv, ver, createdAt, now); } }
    record PaymentCaptureRecord(UUID captureId, String tenantId, String paymentId, String cdrId, int attemptNo,
            long requestedMinor, Long capturedMinor, String currency, String pspStatus,
            String idempotencyKey, Instant createdAt) { }
    record DailySpendRecord(String tenantId, String driverRef, LocalDate spendDate, String currency,
            long spentMinor, long dailyCapMinor, Instant updatedAt) {
        public DailySpendRecord(String t, String d, LocalDate sd, long sp, long cap, Instant u) {
            this(t, d, sd, "TRY", sp, cap, u); } }
}
