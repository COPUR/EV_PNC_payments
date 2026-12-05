package com.evpnc.payments.security;

import org.springframework.security.core.AuthenticationException;

public class PaymentsAuthenticationException extends AuthenticationException {

    private static final long serialVersionUID = 1L;

    public PaymentsAuthenticationException(String message) {
        super(message);
    }

    public PaymentsAuthenticationException(String message, Throwable cause) {
        super(message, cause);
    }
}
