package com.evpnc.payments.psp;

import com.evpnc.payments.api.PaymentDtos.FaultMode;

/** Anti-corruption port for external PSP pre-authorization, capture, and release. */
public interface PaymentProviderPort {
    PreAuthResult preAuthorize(PreAuthCommand command);
    CaptureResult capture(CaptureCommand command);
    ReleaseResult release(ReleaseCommand command);
    void assertFaultModeAllowed(FaultMode faultMode);
    record PreAuthCommand(String tenantId, String paymentId, String driverRef, long preAuthMinor, String currency) { }
    record PreAuthResult(String pspReference, String status) { }
    record CaptureCommand(String tenantId, String paymentId, String cdrId, long finalMinor, String currency,
            String idempotencyKey, FaultMode faultMode) { }
    record CaptureResult(String pspReference, String status, long capturedMinor) { }
    record ReleaseCommand(String tenantId, String paymentId, String cdrId, long preAuthMinor, String currency) { }
    record ReleaseResult(String pspReference, String status) { }
    class PspTimeoutException extends RuntimeException {
        public PspTimeoutException(String message) { super(message); } }
    class PspDeclinedException extends RuntimeException {
        public PspDeclinedException(String message) { super(message); } }
}
