package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PaymentsWalkingSkeletonSmokeTest {

    @LocalServerPort
    private int port;

    @Autowired
    private PaymentSagaService paymentSagaService;

    @Test
    void bootsApplicationExposesHealthProbesAndRunsSagaSmokeFlow() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            for (String path : new String[] {
                "/actuator/health",
                "/actuator/health/liveness",
                "/actuator/health/readiness"
            }) {
                HttpRequest request = HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + path))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode(), "Expected HTTP 200 from " + path);
                assertTrue(response.body().contains("\"status\""), "Expected status field from " + path);
                assertTrue(response.body().contains("\"UP\""), "Expected UP status from " + path);
            }
        }

        var authorized = paymentSagaService.authorize("pay-smoke-1", "drv-smoke-1", 25000L, "TRY");
        assertEquals(PaymentSagaService.PaymentState.AUTHORIZED, authorized.state());
        assertEquals(authorized, paymentSagaService.authorize("pay-smoke-1", "drv-smoke-1", 25000L, "TRY"));

        var captured = paymentSagaService.captureFromCdr("pay-smoke-1", 18500L);
        assertEquals(PaymentSagaService.PaymentState.CAPTURED, captured.state());

        var refunded = paymentSagaService.refund("pay-smoke-1");
        assertEquals(PaymentSagaService.PaymentState.REFUNDED, refunded.state());

        List<PaymentSagaService.PaymentState> smokeStates = paymentSagaService.outboxSnapshot().stream()
            .filter(event -> "pay-smoke-1".equals(event.partitionKey())
                && "ev.payment.payment-state-changed.v1".equals(event.topic()))
            .map(PaymentSagaService.OutboxEvent::state)
            .toList();
        assertEquals(
            List.of(
                PaymentSagaService.PaymentState.AUTHORIZED,
                PaymentSagaService.PaymentState.CAPTURED,
                PaymentSagaService.PaymentState.REFUNDED
            ),
            smokeStates
        );
    }
}
