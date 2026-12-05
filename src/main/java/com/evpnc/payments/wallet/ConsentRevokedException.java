package com.evpnc.payments.wallet;

public class ConsentRevokedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ConsentRevokedException(String message) {
        super(message);
    }
}
