package com.evpnc.payments.wallet;

public class SpendCapExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public SpendCapExceededException(String message) {
        super(message);
    }
}
