package com.evpnc.payments.api;

import org.springframework.http.HttpStatus;

/** HTTP boundary exception mapped to RFC 9457 {@link org.springframework.http.ProblemDetail}. */
public class PaymentApiException extends RuntimeException {
    private final HttpStatus status;
    private final String code;
    private final String decision;
    public PaymentApiException(HttpStatus status, String code, String msg) { this(status, code, msg, null); }
    public PaymentApiException(HttpStatus status, String code, String msg, String decision) {
        super(msg); this.status = status; this.code = code; this.decision = decision; }
    public static PaymentApiException bad(String code, String msg) {
        return new PaymentApiException(HttpStatus.BAD_REQUEST, code, msg); }
    public HttpStatus status() { return status; }
    public String code() { return code; }
    public String decision() { return decision; }
}
