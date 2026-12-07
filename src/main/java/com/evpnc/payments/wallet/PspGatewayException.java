package com.evpnc.payments.wallet;

public class PspGatewayException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public PspGatewayException(String message) {
        super(message);
    }
}
