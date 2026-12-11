package com.evpnc.payments.psp;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos.FaultMode;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.http.HttpStatus;

/** Dry-run PSP adapter supporting {@code NORMAL}, {@code DECLINE}, and {@code TIMEOUT_ONCE}; fails closed in prod. */
public class DryRunPspAdapter implements PaymentProviderPort {
    private final String pspMode, envProfile;
    private final boolean faultInjectionEnabled;
    private final Set<String> timedOutOnceKeys = ConcurrentHashMap.newKeySet();
    public DryRunPspAdapter(String pspMode, String envProfile, boolean faultInjectionEnabled,
            String liveBaseUrl, String liveApiKey) {
        this.pspMode = (pspMode == null || pspMode.isBlank()) ? "dry-run" : pspMode.trim();
        this.envProfile = (envProfile == null || envProfile.isBlank()) ? "local" : envProfile.trim();
        this.faultInjectionEnabled = faultInjectionEnabled; if ("live".equalsIgnoreCase(this.pspMode)) {
            if (liveBaseUrl == null || liveBaseUrl.isBlank() || liveApiKey == null || liveApiKey.isBlank()) {
                throw new IllegalStateException("CON_PSP_ADAPTER_MODE=live requires credentials"); }
            throw new IllegalStateException("Live PSP adapter is not provisioned in this build"); }
        if (!"dry-run".equalsIgnoreCase(this.pspMode)) { throw new IllegalStateException("Bad mode: " + this.pspMode); }
    }
    @Override public void assertFaultModeAllowed(FaultMode fm) { if (fm == null || fm == FaultMode.NORMAL) { return; }
        if (!faultInjectionEnabled || "production".equalsIgnoreCase(envProfile) || "live".equalsIgnoreCase(pspMode)) {
            throw new PaymentApiException(HttpStatus.FORBIDDEN, "FAULT_INJECTION_DISABLED", "Fault disabled"); } }
    @Override public PreAuthResult preAuthorize(PreAuthCommand c) {
        return new PreAuthResult("dryrun-auth-" + c.paymentId(), "AUTHORIZED"); }
    @Override public CaptureResult capture(CaptureCommand c) {
        FaultMode mode = c.faultMode() == null ? FaultMode.NORMAL : c.faultMode(); assertFaultModeAllowed(mode);
        if (mode == FaultMode.DECLINE) { throw new PspDeclinedException("Dry-run decline: " + c.paymentId()); }
        if (mode == FaultMode.TIMEOUT_ONCE && timedOutOnceKeys.add(c.idempotencyKey())) {
            throw new PspTimeoutException("Dry-run timeout: " + c.paymentId()); }
        return new CaptureResult("dryrun-cap-" + c.paymentId(), "CAPTURED", c.finalMinor()); }
    @Override public ReleaseResult release(ReleaseCommand c) {
        return new ReleaseResult("dryrun-rel-" + c.paymentId(), "RELEASED"); }
}
