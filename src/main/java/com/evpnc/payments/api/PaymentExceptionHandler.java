package com.evpnc.payments.api;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Global RFC 9457 {@link ProblemDetail} exception handler for the Payments API. */
@RestControllerAdvice
public class PaymentExceptionHandler {
    private static final String PREFIX = "https://errors.evpnc.org/payments/";
    private final Clock clock;
    public PaymentExceptionHandler(ObjectProvider<Clock> cp) { this.clock = cp.getIfAvailable(Clock::systemUTC); }
    @ExceptionHandler(PaymentApiException.class) public ResponseEntity<ProblemDetail> handleApi(
            PaymentApiException e, HttpServletRequest r) {
        return rp(e.status(), e.code(), e.getMessage(), e.decision(), r); }
    @ExceptionHandler(MissingRequestHeaderException.class) public ResponseEntity<ProblemDetail> handleHdr(
            MissingRequestHeaderException e, HttpServletRequest r) {
        return rp(HttpStatus.BAD_REQUEST, "MISSING_HEADER", "Missing header: " + e.getHeaderName(), null, r); }
    @ExceptionHandler(HttpMessageNotReadableException.class) public ResponseEntity<ProblemDetail> handleJson(
            HttpMessageNotReadableException e, HttpServletRequest r) {
        return rp(HttpStatus.BAD_REQUEST, "INVALID_JSON", "Malformed JSON request body", null, r); }
    @ExceptionHandler({MethodArgumentNotValidException.class, IllegalArgumentException.class})
    public ResponseEntity<ProblemDetail> handleBadArg(Exception e, HttpServletRequest r) {
        String m = e.getMessage() != null ? e.getMessage() : "Bad arg";
        return rp(HttpStatus.BAD_REQUEST, "INVALID_ARGUMENT", m, null, r); }
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class) public ResponseEntity<ProblemDetail> handleMethod(
            HttpRequestMethodNotSupportedException e, HttpServletRequest r) {
        return rp(HttpStatus.METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED", "Unsupported: " + e.getMethod(), null, r); }
    @ExceptionHandler(Exception.class) public ResponseEntity<ProblemDetail> handleErr(
            Exception e, HttpServletRequest r) {
        return rp(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected internal error", null, r); }
    private ResponseEntity<ProblemDetail> rp(HttpStatus st, String c, String d, String dec, HttpServletRequest req) {
        return ResponseEntity.status(st).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(
                problem(st, c, d, dec, req.getHeader("X-Correlation-Id"), req.getRequestURI(), clock.instant())); }
    public static ProblemDetail problem(HttpStatus st, String code, String detail, String decision,
            String corr, String uri, Instant now) { ProblemDetail p = ProblemDetail.forStatusAndDetail(st, detail);
        p.setType(URI.create(PREFIX + code.toLowerCase(Locale.ROOT).replace('_', '-')));
        p.setTitle(st.getReasonPhrase()); p.setInstance(URI.create(uri));
        p.setProperty("code", code); p.setProperty("timestamp", now.toString());
        if (decision != null && !decision.isBlank()) { p.setProperty("decision", decision); }
        if (corr != null && !corr.isBlank()) { p.setProperty("correlationId", corr.trim()); } return p; }
    public static Map<String, Object> problemMap(HttpStatus st, String code, String detail, String decision,
            String corr, String uri, Instant now) { Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", PREFIX + code.toLowerCase(Locale.ROOT).replace('_', '-'));
        m.put("title", st.getReasonPhrase()); m.put("status", st.value()); m.put("detail", detail);
        m.put("instance", uri); m.put("code", code); m.put("timestamp", now.toString());
        if (decision != null && !decision.isBlank()) { m.put("decision", decision); }
        if (corr != null && !corr.isBlank()) { m.put("correlationId", corr.trim()); } return m; }
}
