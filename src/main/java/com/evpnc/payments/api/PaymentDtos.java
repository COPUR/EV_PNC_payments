package com.evpnc.payments.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;

/** Request/response DTOs and domain enums for the EV_PNC Payments REST API (integer minor units only). */
public final class PaymentDtos {
    private PaymentDtos() { }
    public enum PaymentState { AUTHORIZED, CAPTURE_PENDING_RETRY, CAPTURED, RELEASED, REFUNDED }
    public enum FaultMode { NORMAL, DECLINE, TIMEOUT_ONCE; public static FaultMode parse(String raw) {
            if (raw == null || raw.isBlank()) { return NORMAL; }
            try { return FaultMode.valueOf(raw.trim().toUpperCase(Locale.ROOT)); }
            catch (IllegalArgumentException ex) {
                throw PaymentApiException.bad("INVALID_FAULT_MODE", "Bad faultMode"); } } }
    public record AuthorizePaymentRequest(String paymentId, String driverRef, String contractId, String emaid,
            String purposeCode, String hubId, Long preAuthMinor, String currency, Long dailyCapMinor) { }
    public record CaptureCdrRequest(String paymentId, String cdrId, String driverRef, BigDecimal energyKwh,
            Long kwhMillis, Long finalMinor, String currency, String faultMode) { }
    public record CaptureAttemptView(int attemptNo, long requestedMinor, Long capturedMinor, String currency,
            String pspStatus, String idempotencyKey, Instant createdAt) { }
    public record PaymentResponse(String paymentId, String tenantId, String driverRef, String contractId, String emaid,
            String cdrId, long preAuthMinor, Long capturedMinor, String currency, PaymentState state, String decision,
            int attemptCount, List<CaptureAttemptView> attempts, String invoiceId, boolean idempotentReplay,
            long version, Instant createdAt, Instant updatedAt) { }
    public record DriverSpendResponse(String tenantId, String driverRef, LocalDate spendDate, long spentMinor,
            long dailyCapMinor, long remainingMinor, String currency) { }
}
