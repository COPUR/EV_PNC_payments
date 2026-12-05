package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.evpnc.payments.wallet.PspGatewayException;
import com.evpnc.payments.wallet.PspGatewayPort;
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
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "payments.security.mtls.trust-forwarded-headers=true",
        "payments.security.mtls.trusted-proxy-ips=127.0.0.1,::1"
    }
)
@Import(TestSecuritySupport.TestJwtKeyConfig.class)
class ContractWalletCompensationIntegrationTest {

    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final String TENANT = "cpo-comp-01";
    private static final String CLIENT_DN = "CN=evpnc-comp-gw,O=EVPnC,C=AE";

    @LocalServerPort
    private int port;

    @MockitoBean
    private PspGatewayPort pspGateway;

    @Test
    void captureFailureCompensatesViaPspReleaseFreesDailyCapAndEmitsDunningEvent() throws Exception {
        when(pspGateway.preAuthorize("pay-comp-e2e", "drv-comp-1", 10_000L, "TRY"))
            .thenReturn("PSP-AUTH-comp");
        when(pspGateway.capture("pay-comp-e2e", "PSP-AUTH-comp", 8_500L, "TRY"))
            .thenThrow(new PspGatewayException("psp_declined_insufficient_funds"));

        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> wltRes = postJson(client, "/v1/contract-wallets", "idem-comp-wlt-1", """
                {
                  "walletId": "wlt-comp-e2e",
                  "contractId": "ctr-comp-1",
                  "emaid": "TR-EVC-880101",
                  "vehicleRef": "veh-comp-1",
                  "driverRef": "drv-comp-1",
                  "consentGrantId": "grt-comp-1",
                  "mandateId": "mnd-comp-1",
                  "perTxCapMinor": 15000,
                  "dailyCapMinor": 15000,
                  "currency": "TRY"
                }
                """);
            assertEquals(201, wltRes.statusCode());

            HttpResponse<String> preRes = postJson(client, "/v1/contract-wallets/wlt-comp-e2e/pre-auth",
                "idem-comp-pre-1", """
                    {
                      "paymentId": "pay-comp-e2e",
                      "mandateId": "mnd-comp-1",
                      "preAuthMinor": 10000,
                      "currency": "TRY"
                    }
                    """);
            assertEquals(201, preRes.statusCode());

            HttpResponse<String> capRes = postJson(client, "/v1/payments/pay-comp-e2e/capture",
                "idem-comp-cap-1", "{\"cdrId\":\"cdr-comp-e2e\",\"finalCdrMinor\":8500}");
            assertEquals(502, capRes.statusCode());
            assertTrue(capRes.body().contains("\"psp_capture_failed_compensated\""));

            HttpResponse<String> payRes = getJson(client, "/v1/payments/pay-comp-e2e");
            assertEquals(200, payRes.statusCode());
            assertTrue(payRes.body().contains("\"COMPENSATED_RELEASED\""));
            assertTrue(payRes.body().contains("\"dunningRequired\":true"));

            HttpResponse<String> walletAfter = getJson(client, "/v1/contract-wallets/wlt-comp-e2e");
            assertEquals(200, walletAfter.statusCode());
            assertTrue(walletAfter.body().contains("\"dailySpentMinor\":0"));

            HttpResponse<String> outboxRes = getJson(client, "/v1/payments/outbox");
            assertEquals(200, outboxRes.statusCode());
            assertTrue(outboxRes.body().contains("ev.payment.payment-capture-compensated.v1"));
        }

        verify(pspGateway).release(anyString(), anyString(), anyString());
        verify(pspGateway).capture(anyString(), anyString(), anyLong(), anyString());
    }

    private HttpResponse<String> postJson(
        HttpClient client,
        String path,
        String idemKey,
        String body
    ) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", adminJwt())
            .header("X-Forwarded-Client-Cert", "Subject=\"" + CLIENT_DN + "\";URI=spiffe://evpnc/comp")
            .header("X-Tenant-Id", TENANT)
            .header("Idempotency-Key", idemKey)
            .header("traceparent", TRACEPARENT)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getJson(HttpClient client, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", adminJwt())
            .header("X-Forwarded-Client-Cert", "Subject=\"" + CLIENT_DN + "\";URI=spiffe://evpnc/comp")
            .header("X-Tenant-Id", TENANT)
            .GET()
            .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static String adminJwt() {
        return TestSecuritySupport.signedBearerToken(
            "comp-admin", List.of("PAYMENTS_ADMIN"), List.of(), TENANT, null, Instant.now().plusSeconds(3600)
        );
    }
}
