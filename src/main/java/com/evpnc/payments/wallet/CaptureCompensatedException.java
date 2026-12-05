package com.evpnc.payments.wallet;

public class CaptureCompensatedException extends PspGatewayException {
    private static final long serialVersionUID = 1L;

    public CaptureCompensatedException(String message) {
        super(message);
    }
}
