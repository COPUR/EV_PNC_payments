package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "payments.security.mtls.trust-forwarded-headers=true",
        "payments.security.mtls.trusted-proxy-ips=127.0.0.1,::1"
    }
)
@Import(TestSecuritySupport.TestJwtKeyConfig.class)
class PaymentsWalkingSkeletonSmokeTest {

    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final String TENANT = "cpo-e2e-01";
    private static final String CLIENT_DN = "CN=evpnc-e2e-gw,O=EVPnC,C=AE";

    @LocalServerPort
    private int port;

    @Test
    void executesActuatorHealthAndConsentedWalletEndToEndJourney() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            for (String path : new String[] {
                "/actuator/health",
                "/actuator/health/liveness",
                "/actuator/health/readiness"
            }) {
                HttpResponse<String> health = sendGet(client, path, null);
                assertEquals(200, health.statusCode(), "Expected HTTP 200 for " + path);
                assertTrue(health.body().contains("\"UP\""), "Expected UP status for " + path);
            }

            HttpResponse<String> walletRes = sendPost(client, "/v1/contract-wallets",
                "idem-e2e-wlt-1", """
                    {
                      "walletId": "wlt-e2e-1",
                      "contractId": "ctr-e2e-1",
                      "emaid": "TR-EVC-990101",
                      "vehicleRef": "veh-e2e-1",
                      "driverRef": "drv-e2e-1",
                      "consentGrantId": "grt-e2e-1",
                      "mandateId": "mnd-e2e-1",
                      "perTxCapMinor": 15000,
                      "dailyCapMinor": 30000,
                      "currency": "TRY"
                    }
                    """);
            assertEquals(201, walletRes.statusCode());

            HttpResponse<String> preAuthRes = sendPost(client, "/v1/contract-wallets/wlt-e2e-1/pre-auth",
                "idem-e2e-pre-1", """
                    {
                      "paymentId": "pay-e2e-1",
                      "mandateId": "mnd-e2e-1",
                      "sessionId": "sess-e2e-1",
                      "preAuthMinor": 12000,
                      "currency": "TRY"
                    }
                    """);
            assertEquals(201, preAuthRes.statusCode());

            HttpResponse<String> captureRes = sendPost(client, "/v1/payments/pay-e2e-1/capture",
                "idem-e2e-cap-1", "{\"cdrId\":\"cdr-e2e-1\",\"finalCdrMinor\":9250}");
            assertEquals(200, captureRes.statusCode());
            assertTrue(captureRes.body().contains("\"CAPTURED\""));

            HttpResponse<String> outboxRes = sendGet(client, "/v1/payments/outbox", "cpo-e2e-01");
            assertEquals(200, outboxRes.statusCode());
            assertTrue(outboxRes.body().contains("\"ce_id\""));
            assertTrue(outboxRes.body().contains("\"mandateid\":\"mnd-e2e-1\""));
            assertTrue(outboxRes.body().contains("\"traceparent\":\"" + TRACEPARENT + "\""));

            HttpResponse<String> revokeRes = sendPost(client, "/v1/contract-wallets/wlt-e2e-1/revoke",
                "idem-e2e-rev-1", "{\"reason\":\"driver_stopped_pnc\"}");
            assertEquals(200, revokeRes.statusCode());

            HttpResponse<String> blockedAfterRevoke = sendPost(client, "/v1/contract-wallets/wlt-e2e-1/pre-auth",
                "idem-e2e-pre-2", """
                    {
                      "paymentId": "pay-e2e-2",
                      "mandateId": "mnd-e2e-1",
                      "preAuthMinor": 5000,
                      "currency": "TRY"
                    }
                    """);
            assertEquals(403, blockedAfterRevoke.statusCode());
        }
    }

    private HttpResponse<String> sendGet(HttpClient client, String path, String tenant) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .timeout(Duration.ofSeconds(5))
            .GET();
        if (tenant != null) {
            builder.header("Authorization", adminJwt());
            builder.header("X-Forwarded-Client-Cert", "Subject=\"" + CLIENT_DN + "\";URI=spiffe://evpnc/e2e");
            builder.header("X-Tenant-Id", tenant);
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendPost(
        HttpClient client,
        String path,
        String idempotencyKey,
        String body
    ) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", adminJwt())
            .header("X-Forwarded-Client-Cert", "Subject=\"" + CLIENT_DN + "\";URI=spiffe://evpnc/e2e")
            .header("X-Tenant-Id", TENANT)
            .header("Idempotency-Key", idempotencyKey)
            .header("X-Request-ID", "req-e2e-100")
            .header("traceparent", TRACEPARENT)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String adminJwt() {
        return TestSecuritySupport.signedBearerToken(
            "smoke-admin", List.of("PAYMENTS_ADMIN"), List.of(), TENANT, null, Instant.now().plusSeconds(3600)
        );
    }
}
