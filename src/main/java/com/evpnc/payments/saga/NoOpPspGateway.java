package com.evpnc.payments.saga;

import org.springframework.stereotype.Component;

/**
 * Default no-op PSP gateway used until the external Masterpass/PSP adapter (PAY-02) is wired.
 */
@Component
public class NoOpPspGateway implements PspGateway {

    @Override
    public void preAuthorize(String paymentId, String driverRef, long preAuthMinor, String currency) {
        // Intentional no-op placeholder until PAY-02 PSP adapter integration.
    }

    @Override
    public void capture(String paymentId, long finalCdrMinor, String currency) {
        // Intentional no-op placeholder until PAY-02 PSP adapter integration.
    }

    @Override
    public void refund(String paymentId, long amountMinor, String currency) {
        // Intentional no-op placeholder until PAY-02 PSP adapter integration.
    }
}
