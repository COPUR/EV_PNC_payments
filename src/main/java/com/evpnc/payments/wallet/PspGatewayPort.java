package com.evpnc.payments.wallet;

public interface PspGatewayPort {
    String preAuthorize(String paymentId, String driverRef, long amountMinor, String currency);

    String capture(String paymentId, String pspReference, long finalMinor, String currency);

    void release(String paymentId, String pspReference, String reason);

    String refund(String paymentId, String pspReference, long refundMinor, String currency, String reason);
}
