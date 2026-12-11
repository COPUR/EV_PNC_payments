package com.evpnc.payments.saga;

/**
 * Anti-corruption port for external PSP pre-authorization, capture, and refund calls.
 */
public interface PspGateway {

    void preAuthorize(String paymentId, String driverRef, long preAuthMinor, String currency);

    void capture(String paymentId, long finalCdrMinor, String currency);

    void refund(String paymentId, long amountMinor, String currency);
}
