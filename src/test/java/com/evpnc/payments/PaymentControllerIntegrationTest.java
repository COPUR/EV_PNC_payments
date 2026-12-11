package com.evpnc.payments;

import com.evpnc.payments.outbox.InMemoryOutboxRepository;
import com.evpnc.payments.outbox.OutboxRepository;
import com.evpnc.payments.store.InMemoryPaymentRepository;
import com.evpnc.payments.store.PaymentRepository;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.ObjectMapper;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class PaymentControllerIntegrationTest {
    private static final HttpServer MOCK_HTTP;
    private static final List<String> INVOICE_CALLS = new CopyOnWriteArrayList<>();
    private static final List<String> AUTH_HDRS = new CopyOnWriteArrayList<>();
    private static final ObjectMapper OM = new ObjectMapper(); static { try {
            MOCK_HTTP = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            MOCK_HTTP.createContext("/v1/decisions/evaluate", ex -> {
                String b = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                byte[] out = (b.contains("d-deny") ? "{\"outcome\":\"DENY\"}" : "{\"outcome\":\"ALLOW\"}")
                        .getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(b.contains("d-err") ? 500 : 200, out.length);
                try (var os = ex.getResponseBody()) { os.write(out); }
            }); MOCK_HTTP.createContext("/v1/invoices/events/cdr", ex -> {
                INVOICE_CALLS.add("cdr"); String a = ex.getRequestHeaders().getFirst("Authorization");
                if (a != null) { AUTH_HDRS.add(a); }
                byte[] out = "{\"status\":\"OK\"}".getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, out.length); try (var os = ex.getResponseBody()) { os.write(out); }
            }); MOCK_HTTP.createContext("/v1/invoices/events/payment-captured", ex -> {
                Map<?, ?> p = OM.readValue(ex.getRequestBody().readAllBytes(), Map.class);
                INVOICE_CALLS.add("cap:" + p.get("paymentId"));
                byte[] out = ("{\"invoice\":{\"invoiceId\":\"GIB-" + p.get("paymentId") + "\"}}")
                        .getBytes(StandardCharsets.UTF_8); ex.sendResponseHeaders(200, out.length);
                try (var os = ex.getResponseBody()) { os.write(out); }
            }); MOCK_HTTP.start(); } catch (Exception ex) { throw new IllegalStateException(ex); } }
    @DynamicPropertySource static void props(DynamicPropertyRegistry r) {
        String u = "http://127.0.0.1:" + MOCK_HTTP.getAddress().getPort();
        r.add("payments.clients.decision-base-url", () -> u); r.add("payments.clients.invoicing-base-url", () -> u); }
    @AfterAll static void stopSrv() { MOCK_HTTP.stop(0); }
    @Autowired MockMvc mvc;
    @Autowired PaymentRepository payRepo;
    @Autowired OutboxRepository outRepo;
    @BeforeEach void reset() {
        INVOICE_CALLS.clear(); AUTH_HDRS.clear(); if (payRepo instanceof InMemoryPaymentRepository m) { m.clear(); }
        if (outRepo instanceof InMemoryOutboxRepository o) { o.clear(); } }
    @Test
    void scenariosOneThroughFourPlusCapDecisionAndOutboxControls() throws Exception {
        String s1 = "{\"paymentId\":\"pay-1\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\",\"preAuthMinor\":50000}";
        mvc.perform(post("/v1/payments/authorize").header("X-Tenant-Id", "T1").header("Authorization", "Bearer tok1")
                .contentType("application/json").content(s1)).andExpect(status().isCreated())
                .andExpect(jsonPath("$.state").value("AUTHORIZED")).andExpect(jsonPath("$.decision").value("ACCEPTED"));
        postJson("/v1/payments/authorize", s1).andExpect(status().isOk())
                .andExpect(jsonPath("$.idempotentReplay").value(true));
        String c1 = "{\"paymentId\":\"pay-1\",\"cdrId\":\"CDR-1\",\"driverRef\":\"d-1\","
                + "\"energyKwh\":32.5,\"finalMinor\":39000,\"currency\":\"TRY\"}";
        mvc.perform(post("/v1/payments/cdrs").header("X-Tenant-Id", "t1").header("Authorization", "Bearer tok1")
                .contentType("application/json").content(c1)).andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("CAPTURED")).andExpect(jsonPath("$.capturedMinor").value(39000))
                .andExpect(jsonPath("$.invoiceId").value("GIB-pay-1")).andExpect(jsonPath("$.version").value(2));
        assertEquals(List.of("cdr", "cap:pay-1"), INVOICE_CALLS); assertEquals(List.of("Bearer tok1"), AUTH_HDRS);
        postJson("/v1/payments/cdrs", c1).andExpect(status().isOk())
                .andExpect(jsonPath("$.idempotentReplay").value(true)); assertEquals(2, INVOICE_CALLS.size());
        postJson("/v1/payments/cdrs", "{\"paymentId\":\"pay-1\",\"cdrId\":\"CDR-1\",\"finalMinor\":40000}")
                .andExpect(status().isConflict()).andExpect(content().contentType("application/problem+json"));
        INVOICE_CALLS.clear(); postJson("/v1/payments/authorize",
                "{\"paymentId\":\"pay-2\",\"driverRef\":\"d-2\",\"emaid\":\"TR*C2\",\"preAuthMinor\":20000}")
                .andExpect(status().isCreated()); postJson("/v1/payments/cdrs",
                "{\"paymentId\":\"pay-2\",\"cdrId\":\"CDR-2\",\"finalMinor\":12000,\"faultMode\":\"DECLINE\"}")
                .andExpect(status().isOk()).andExpect(jsonPath("$.state").value("RELEASED"))
                .andExpect(jsonPath("$.capturedMinor").value(0)).andExpect(jsonPath("$.decision").value("DECLINED"));
        assertTrue(INVOICE_CALLS.isEmpty());
        mvc.perform(get("/v1/payments/drivers/d-2/spend").header("X-Tenant-Id", "t1")).andExpect(status().isOk())
                .andExpect(jsonPath("$.spentMinor").value(0)).andExpect(jsonPath("$.remainingMinor").value(150000));
        postJson("/v1/payments/authorize",
                "{\"paymentId\":\"pay-3\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\",\"preAuthMinor\":20000}")
                .andExpect(status().isCreated());
        postJson("/v1/payments/cdrs", "{\"paymentId\":\"pay-3\",\"cdrId\":\"CDR-3\",\"kwhMillis\":10000,"
                + "\"finalMinor\":12000,\"faultMode\":\"TIMEOUT_ONCE\"}").andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("CAPTURED")).andExpect(jsonPath("$.attemptCount").value(2));
        postJson("/v1/payments/authorize", "{\"paymentId\":\"pay-4\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\"}")
                .andExpect(status().isCreated()).andExpect(jsonPath("$.preAuthMinor").value(99000));
        postJson("/v1/payments/authorize",
                "{\"paymentId\":\"pay-5\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\",\"preAuthMinor\":100000}")
                .andExpect(status().isUnprocessableEntity()).andExpect(jsonPath("$.decision").value("BLOCKED"));
        postJson("/v1/payments/authorize",
                "{\"paymentId\":\"pay-6\",\"driverRef\":\"d-deny\",\"emaid\":\"TR*C3\",\"preAuthMinor\":1000}")
                .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("CONSENT_DENIED"));
        mvc.perform(get("/v1/payments?driverRef=d-1").header("X-Tenant-Id", "t1")).andExpect(status().isOk());
        mvc.perform(get("/v1/payments/pay-1").header("X-Tenant-Id", "t1")).andExpect(status().isOk());
        mvc.perform(get("/v1/payments/outbox/events?status=PENDING").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$[0].aggregateId").value("pay-1"));
        mvc.perform(get("/v1/payments/outbox/status").header("X-Tenant-Id", "t1")).andExpect(status().isOk());
        postJson("/v1/payments/outbox/relay/pause", "").andExpect(status().isOk());
        postJson("/v1/payments/outbox/relay/resume", "").andExpect(status().isOk());
        postJson("/v1/payments/outbox/relay/flush", "{\"maxEvents\":1}").andExpect(status().isOk());
        postJson("/v1/payments/outbox/relay/restart", "{\"flushImmediately\":false}").andExpect(status().isOk());
        mvc.perform(get("/v1/payments/pay-missing").header("X-Tenant-Id", "t1")).andExpect(status().isNotFound());
        mvc.perform(post("/v1/payments/authorize")).andExpect(status().isBadRequest());
        postJson("/v1/payments/authorize", "{bad").andExpect(status().isBadRequest());
        postJson("/v1/payments/authorize", "{\"paymentId\":\"pay-cap\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\","
                + "\"preAuthMinor\":1000,\"dailyCapMinor\":200000}").andExpect(status().isBadRequest());
        postJson("/v1/payments/cdrs", "{\"paymentId\":\"pay-1\",\"cdrId\":\"CDR-1\",\"finalMinor\":0}")
                .andExpect(status().isBadRequest());
        postJson("/v1/payments/authorize", "{\"paymentId\":\"pay-eur\",\"driverRef\":\"d-1\",\"emaid\":\"TR*C1\","
                + "\"preAuthMinor\":5000,\"currency\":\"EUR\"}").andExpect(status().isCreated());
        postJson("/v1/payments/cdrs", "{\"paymentId\":\"pay-eur\",\"cdrId\":\"CDR-EUR\",\"finalMinor\":2500,"
                + "\"currency\":\"EUR\"}").andExpect(status().isOk()).andExpect(jsonPath("$.currency").value("EUR"));
        mvc.perform(get("/v1/payments/drivers/d-1/spend?currency=EUR").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.spentMinor").value(2500))
                .andExpect(jsonPath("$.currency").value("EUR"));
        mvc.perform(get("/v1/payments/drivers/d-1/spend?currency=TRY").header("X-Tenant-Id", "t1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.spentMinor").value(51000))
                .andExpect(jsonPath("$.currency").value("TRY")); }
    private ResultActions postJson(String path, String body) throws Exception {
        return mvc.perform(post(path).header("X-Tenant-Id", "t1").contentType("application/json").content(body)); }
}
