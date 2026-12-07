package com.evpnc.payments.wallet;

public class WalletConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public WalletConflictException(String message) {
        super(message);
    }
}
