package com.evpnc.payments.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

/** Fail-closed Decision PDP client and idempotent Invoicing event client. */
public class PaymentIntegrationClients {
    private static final Logger log = LoggerFactory.getLogger(PaymentIntegrationClients.class);
    private final String decisionUrl, invoicingUrl;
    private final ObjectMapper mapper;
    private final HttpClient http;
    private final Duration timeout;
    private final boolean allowBlankDecisionForTest;
    public PaymentIntegrationClients(String decUrl, String invUrl, ObjectMapper mapper, long timeoutMs) {
        this(decUrl, invUrl, mapper, timeoutMs, false); }
    public PaymentIntegrationClients(
            String decUrl, String invUrl, ObjectMapper mapper, long timeoutMs, boolean allowBlankDecisionForTest) {
        this.decisionUrl = trimSlash(decUrl); this.invoicingUrl = trimSlash(invUrl);
        this.mapper = Objects.requireNonNull(mapper);
        long ms = Math.max(500L, timeoutMs); this.timeout = Duration.ofMillis(ms);
        this.allowBlankDecisionForTest = allowBlankDecisionForTest;
        this.http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofMillis(Math.min(ms, 2000L))).build(); }
    public boolean isConsentAllowed(String t, String drv, String hub, String purp,
            String auth, String corr, String tr) {
        if (decisionUrl.isBlank()) {
            if (allowBlankDecisionForTest) { return true; }
            log.warn("Fail-closed consent check: CON_DECISION_BASE_URL is blank");
            return false; }
        Map<String, Object> body = Map.of("driverRef", drv, "hubId", nb(hub, "hubject"), "purposeCode",
                nb(purp, "CHARGING-AUTHORISATION"), "requestedDataCategories", List.of("EMAID_CONTRACT_REF"),
                "correlationId", corr);
        return post(decisionUrl + "/v1/decisions/evaluate", body, t, auth, corr, tr, false)
                .map(m -> "ALLOW".equalsIgnoreCase(String.valueOf(m.get("outcome")))).orElse(false); }
    public Optional<String> notifyPaymentCaptured(String t, String payId, String cdrId, String drv, long kwhMillis,
            long totalMinor, String cur, Instant capAt, String auth, String reqId, String tr) {
        if (invoicingUrl.isBlank()) { return Optional.empty(); }
        var cdr = Map.<String, Object>of("paymentId", payId, "cdrId", cdrId, "driverRef", drv, "kwhMillis", kwhMillis);
        var cap = Map.<String, Object>of("paymentId", payId, "totalMinor", totalMinor, "currency", cur,
                "driverRef", drv, "capturedAt", capAt.toString());
        Optional<String> cId = invId(postWithRetry(
                invoicingUrl + "/v1/invoices/events/cdr", cdr, t, auth, reqId, tr, true));
        return invId(postWithRetry(
                invoicingUrl + "/v1/invoices/events/payment-captured", cap, t, auth, reqId, tr, true))
                .or(() -> cId); }
    private Optional<Map<?, ?>> postWithRetry(String url, Map<String, Object> pay, String t, String auth,
            String reqId, String tr, boolean useReqId) {
        Optional<Map<?, ?>> res = post(url, pay, t, auth, reqId, tr, useReqId);
        if (res.isPresent()) { return res; }
        try { Thread.sleep(50L); } catch (InterruptedException ex) {
            Thread.currentThread().interrupt(); return Optional.empty(); }
        return post(url, pay, t, auth, reqId, tr, useReqId); }
    private Optional<Map<?, ?>> post(String url, Map<String, Object> pay, String t, String auth,
            String reqId, String tr, boolean useReqId) { try {
            HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(timeout)
                    .header("Content-Type", "application/json").header("X-Tenant-Id", t);
            if (auth != null && !auth.isBlank()) { b.header("Authorization", auth); }
            if (reqId != null && !reqId.isBlank()) { b.header(useReqId ? "X-Request-ID" : "X-Correlation-Id", reqId); }
            if (tr != null && !tr.isBlank()) { b.header("traceparent", tr); }
            HttpResponse<String> r = http.send(b.POST(HttpRequest.BodyPublishers.ofString(
                    mapper.writeValueAsString(pay))).build(), HttpResponse.BodyHandlers.ofString());
            return (r.statusCode() >= 200 && r.statusCode() < 300 && r.body() != null)
                    ? Optional.ofNullable(mapper.readValue(r.body(), Map.class)) : Optional.empty();
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); return Optional.empty(); }
        catch (IOException | RuntimeException ex) {
            log.warn("POST {} failed: {}", url, ex.getMessage()); return Optional.empty(); } }
    private static Optional<String> invId(Optional<Map<?, ?>> parsed) {
        if (parsed.isPresent() && parsed.get().get("invoice") instanceof Map<?, ?> inv
                && inv.get("invoiceId") != null && !String.valueOf(inv.get("invoiceId")).isBlank()) {
            return Optional.of(String.valueOf(inv.get("invoiceId"))); } return Optional.empty(); }
    private static String nb(String v, String def) { return (v != null && !v.isBlank()) ? v.trim() : def; }
    private static String trimSlash(String s) { if (s == null) { return ""; }
        String t = s.trim(); return t.endsWith("/") ? t.substring(0, t.length() - 1) : t; }
}
