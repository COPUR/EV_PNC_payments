package com.evpnc.payments.wallet;

import org.springframework.stereotype.Component;

@Component
public class StubPspGatewayAdapter implements PspGatewayPort {

    @Override
    public String preAuthorize(String paymentId, String driverRef, long amountMinor, String currency) {
        return "PSP-AUTH-" + paymentId;
    }

    @Override
    public String capture(String paymentId, String pspReference, long finalMinor, String currency) {
        return "PSP-CAP-" + paymentId;
    }

    @Override
    public void release(String paymentId, String pspReference, String reason) {
        // Deterministic no-op release in local sandbox stub; live adapter invokes PSP void API.
    }

    @Override
    public String refund(String paymentId, String pspReference, long refundMinor, String currency, String reason) {
        return "PSP-REF-" + paymentId;
    }
}
