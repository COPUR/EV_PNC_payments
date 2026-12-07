package com.evpnc.payments.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.evpnc.payments.TestSecuritySupport;
import com.evpnc.payments.security.PaymentsAuthenticationException;
import com.evpnc.payments.security.PaymentsSecurityConfig;
import com.evpnc.payments.security.RsaBearerJwtVerifier;
import com.evpnc.payments.wallet.CaptureCompensatedException;
import com.evpnc.payments.wallet.CloudEventHeaders;
import com.evpnc.payments.wallet.CommandOutcome;
import com.evpnc.payments.wallet.ConsentRevokedException;
import com.evpnc.payments.wallet.ContractWalletSagaService;
import com.evpnc.payments.wallet.ContractWalletView;
import com.evpnc.payments.wallet.OutboxEventRecord;
import com.evpnc.payments.wallet.PaymentHoldRecord;
import com.evpnc.payments.wallet.PspGatewayException;
import com.evpnc.payments.wallet.SagaPaymentState;
import com.evpnc.payments.wallet.SpendCapExceededException;
import com.evpnc.payments.wallet.WalletConflictException;
import com.evpnc.payments.wallet.WalletNotFoundException;
import com.evpnc.payments.wallet.WalletStatus;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import javax.security.auth.x500.X500Principal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.json.JsonMapper;

@WebMvcTest(ContractWalletController.class)
@Import({
    PaymentsSecurityConfig.class,
    TestSecuritySupport.TestJwtKeyConfig.class,
    ContractWalletControllerWebMvcTest.FixedClockConfig.class
})
class ContractWalletControllerWebMvcTest {

    private static final String TENANT = "cpo-tr-01";
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final Instant NOW = Instant.parse("2026-12-05T10:00:00Z");
    private static final String CLIENT_DN = "CN=evpnc-emsp-gw,O=EVPnC,C=AE";

    @Autowired
    private WebApplicationContext webApplicationContext;

    @MockitoBean
    private ContractWalletSagaService walletService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext)
            .apply(springSecurity())
            .build();
    }

    @Test
    void registerWalletReturns201Then200OnReplayAndPropagatesHeaders() throws Exception {
        var view = sampleWalletView(WalletStatus.ACTIVE, 0L);
        when(walletService.registerWallet(any(), any()))
            .thenReturn(new CommandOutcome<>(view, false))
            .thenReturn(new CommandOutcome<>(view, true));

        String payload = """
            {
              "walletId": "wlt-100",
              "contractId": "ctr-100",
              "emaid": "TR-EVC-000101",
              "vehicleRef": "veh-alpha-01",
              "driverRef": "drv-alpha-01",
              "consentGrantId": "grt-100",
              "mandateId": "mnd-100",
              "perTxCapMinor": 10000,
              "dailyCapMinor": 25000,
              "currency": "TRY"
            }
            """;
        String adminJwt = adminToken(TENANT);

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-wlt-100")
                .header("X-Request-ID", "req-wlt-1")
                .header("traceparent", TRACEPARENT)
                .contentType(MediaType.APPLICATION_JSON)
                .content(payload))
            .andExpect(status().isCreated())
            .andExpect(header().string("X-Request-ID", "req-wlt-1"))
            .andExpect(header().string("traceparent", TRACEPARENT))
            .andExpect(jsonPath("$.walletId").value("wlt-100"))
            .andExpect(jsonPath("$.status").value("ACTIVE"));

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-wlt-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content(payload))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.walletId").value("wlt-100"));
    }

    @Test
    void enforcesBearerJwtMutualTlsTenantBindingAndRbacWithRfc9457Problems() throws Exception {
        String adminJwt = adminToken(TENANT);
        String readerJwt = TestSecuritySupport.signedBearerToken(
            "reader-1", List.of("PAYMENTS_READER"), List.of("payments:wallet:read"),
            TENANT, null, NOW.plusSeconds(3600)
        );
        String cpoJwt = TestSecuritySupport.signedBearerToken(
            "cpo-1", List.of("CPO_OPERATOR"), List.of("payments:saga:write"),
            TENANT, null, NOW.plusSeconds(3600)
        );
        String expiredJwt = TestSecuritySupport.signedBearerToken(
            "admin-1", List.of("PAYMENTS_ADMIN"), List.of(), TENANT, null, NOW.minusSeconds(10)
        );

        // Missing Authorization -> 401
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        // Expired Bearer JWT -> 401
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", expiredJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        // Unconfigured RSA public key fails closed on verify
        RsaBearerJwtVerifier unconfigured = new RsaBearerJwtVerifier(null, JsonMapper.builder().build());
        PaymentsAuthenticationException missingKeyEx = assertThrows(
            PaymentsAuthenticationException.class,
            () -> unconfigured.verify(adminJwt, NOW)
        );
        assertEquals("JWT verification key not configured", missingKeyEx.getMessage());

        // Configured PEM public key verifies JWT cleanly; invalid PEM fails fast
        String pem = "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TestSecuritySupport.TEST_RSA_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
        RsaBearerJwtVerifier pemVerifier = new RsaBearerJwtVerifier(
            PaymentsSecurityConfig.parseRsaPublicKeyPem(pem),
            JsonMapper.builder().build()
        );
        assertEquals("admin-1", pemVerifier.verify(adminJwt, NOW).subject());
        assertThrows(IllegalStateException.class, () -> PaymentsSecurityConfig.parseRsaPublicKeyPem("not-a-pem"));

        // Missing mTLS cert / identity -> 401
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        // Arbitrary client-supplied X-Client-Cert-DN or X-Forwarded-Client-Cert rejected when untrusted -> 401
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .header("Authorization", adminJwt)
                .header("X-Client-Cert-DN", CLIENT_DN)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .header("Authorization", adminJwt)
                .header("X-Forwarded-Client-Cert", "Subject=\"CN=attacker\";URI=spiffe://evpnc/attacker")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        // X509Certificate thumbprint mismatch with JWT cnf.x5t#S256 -> 401
        byte[] certBytes = "mock-client-cert".getBytes(StandardCharsets.UTF_8);
        String certThumbprint = Base64.getUrlEncoder().withoutPadding()
            .encodeToString(MessageDigest.getInstance("SHA-256").digest(certBytes));
        X509Certificate cert = mock(X509Certificate.class);
        when(cert.getEncoded()).thenReturn(certBytes);
        when(cert.getSubjectX500Principal()).thenReturn(new X500Principal(CLIENT_DN));

        String wrongBoundJwt = TestSecuritySupport.signedBearerToken(
            "cpo-cert", List.of("PAYMENTS_ADMIN"), List.of(), TENANT, "wrong-thumbprint", NOW.plusSeconds(3600)
        );
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", new X509Certificate[] { cert })
                .header("Authorization", wrongBoundJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isUnauthorized())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("unauthorized"));

        // Matching X509Certificate + cnf.x5t#S256 succeeds
        when(walletService.getWallet(TENANT, "wlt-100")).thenReturn(sampleWalletView(WalletStatus.ACTIVE, 0L));
        String boundJwt = TestSecuritySupport.signedBearerToken(
            "cpo-cert", List.of("PAYMENTS_ADMIN"), List.of(), TENANT, certThumbprint, NOW.plusSeconds(3600)
        );
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", new X509Certificate[] { cert })
                .header("Authorization", boundJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk());

        // Cross-tenant JWT claim vs X-Tenant-Id header -> 403
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", "other-tenant"))
            .andExpect(status().isForbidden())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("forbidden"));

        // PAYMENTS_READER attempting wallet registration -> 403
        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", readerJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rbac-1")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {
                      "walletId": "wlt-rbac-1",
                      "contractId": "ctr-100",
                      "emaid": "TR-EVC-000101",
                      "vehicleRef": "veh-alpha-01",
                      "driverRef": "drv-alpha-01",
                      "consentGrantId": "grt-100",
                      "mandateId": "mnd-100",
                      "perTxCapMinor": 10000,
                      "dailyCapMinor": 25000,
                      "currency": "TRY"
                    }
                    """))
            .andExpect(status().isForbidden())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("forbidden"));

        // CPO_OPERATOR attempting refund -> 403
        mockMvc.perform(post("/v1/payments/pay-100/refund")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", cpoJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rbac-2")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"unauthorized_refund\"}"))
            .andExpect(status().isForbidden())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("forbidden"));
    }

    @Test
    void mapsDomainErrorsToRfc9457ProblemDetails() throws Exception {
        when(walletService.preAuthorize(any(), eq("wlt-100"), any()))
            .thenThrow(new SpendCapExceededException("perTxCapMinor exceeded"))
            .thenThrow(new ConsentRevokedException("mandate revoked"))
            .thenThrow(new WalletConflictException("idempotency mismatch"))
            .thenThrow(new PspGatewayException("psp_unavailable"));
        when(walletService.getWallet(TENANT, "wlt-missing"))
            .thenThrow(new WalletNotFoundException("Wallet not found"));
        when(walletService.captureFromCdr(any(), eq("pay-fail"), any()))
            .thenThrow(new CaptureCompensatedException("PSP capture declined; hold released"));

        String adminJwt = adminToken(TENANT);
        String preAuthBody = """
            {
              "paymentId": "pay-100",
              "mandateId": "mnd-100",
              "preAuthMinor": 12000,
              "currency": "TRY"
            }
            """;

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-cap-exceed")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().is(422))
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("spend_cap_exceeded"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-revoked")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isForbidden())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("consent_revoked"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-conflict")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isConflict())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("conflict"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-psp-down")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isBadGateway())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("psp_gateway_error"));

        mockMvc.perform(get("/v1/contract-wallets/wlt-missing")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isNotFound())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("resource_not_found"));

        mockMvc.perform(post("/v1/payments/pay-fail/capture")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-fail-cap")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"cdrId\":\"cdr-1\",\"finalCdrMinor\":5000}"))
            .andExpect(status().isBadGateway())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("psp_capture_failed_compensated"));
    }

    @Test
    void validatesHeadersPayloadMediaTypeAndHttpMethodsWithProblemDetails() throws Exception {
        String adminJwt = adminToken(TENANT);

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("missing_required_header"));

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-json")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{malformed"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        // Unknown JSON field rejected due to fail-on-unknown-properties: true
        mockMvc.perform(post("/v1/contract-wallets/wlt-100/revoke")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-unknown-prop")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"driver_revoked\",\"unexpectedField\":true}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-dto")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("validation_failed"));

        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("traceparent", "bad-traceparent"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        // All-zero W3C trace-id rejected
        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("traceparent", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(post("/v1/contract-wallets")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-ct")
                .contentType(MediaType.TEXT_PLAIN)
                .content("bad"))
            .andExpect(status().isUnsupportedMediaType())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));

        mockMvc.perform(delete("/v1/contract-wallets/wlt-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isMethodNotAllowed())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void listsPaymentOutboxRevokesReleasesAndRefundsCleanly() throws Exception {
        String payloadJson = "{\"paymentId\":\"pay-100\",\"walletId\":\"wlt-100\","
            + "\"state\":\"AUTHORIZED\",\"minorAmount\":5000,\"currency\":\"TRY\",\"dunningRequired\":false}";
        var event = new OutboxEventRecord(
            "ev.payment.payment-state-changed.v1",
            "pay-100",
            "PaymentPreAuthorized",
            payloadJson,
            new CloudEventHeaders(
                "11111111-1111-1111-1111-111111111111",
                "1.0",
                "ev.payment.payment-pre-authorized.v1",
                "urn:evpnc:service:payments",
                NOW,
                "pay-100",
                TRACEPARENT,
                "req-1",
                "mnd-100",
                "pseudonymous",
                TENANT
            )
        );
        when(walletService.outboxSnapshot(TENANT)).thenReturn(List.of(event));
        when(walletService.revokeWallet(any(), eq("wlt-100"), any()))
            .thenReturn(new CommandOutcome<>(sampleWalletView(WalletStatus.REVOKED, 0L), false));
        when(walletService.getPayment(TENANT, "pay-100")).thenReturn(sampleHold(SagaPaymentState.AUTHORIZED));
        when(walletService.releasePreAuthorization(any(), eq("pay-100"), any()))
            .thenReturn(new CommandOutcome<>(sampleHold(SagaPaymentState.RELEASED), false));
        when(walletService.refundCapturedPayment(any(), eq("pay-100"), any()))
            .thenReturn(new CommandOutcome<>(sampleHold(SagaPaymentState.REFUNDED), false));

        String adminJwt = adminToken(TENANT);

        mockMvc.perform(get("/v1/payments/outbox")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.events[0].headers.mandateid").value("mnd-100"))
            .andExpect(jsonPath("$.events[0].payloadJson").value(payloadJson));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/revoke")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rev-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"driver_withdrew\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("REVOKED"));

        mockMvc.perform(get("/v1/payments/pay-100")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("AUTHORIZED"))
            .andExpect(jsonPath("$.occurredDayUtc").doesNotExist());

        mockMvc.perform(post("/v1/payments/pay-100/release")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rel-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"session_cancelled\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("RELEASED"));

        mockMvc.perform(post("/v1/payments/pay-100/refund")
                .requestAttr("jakarta.servlet.request.X509Certificate", mockClientCert())
                .header("Authorization", adminJwt)
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-ref-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"cdr_credit\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("REFUNDED"));
    }

    private static X509Certificate[] mockClientCert() {
        X509Certificate cert = mock(X509Certificate.class);
        when(cert.getSubjectX500Principal()).thenReturn(new X500Principal(CLIENT_DN));
        return new X509Certificate[] { cert };
    }

    private static String adminToken(String tenantId) {
        return TestSecuritySupport.signedBearerToken(
            "admin-1",
            List.of("PAYMENTS_ADMIN"),
            List.of("payments:wallet:write", "payments:saga:write", "payments:refund:write"),
            tenantId,
            null,
            NOW.plusSeconds(3600)
        );
    }

    private static PaymentHoldRecord sampleHold(SagaPaymentState state) {
        return new PaymentHoldRecord(
            "pay-100", TENANT, "wlt-100", "mnd-100", "sess-1", null, "drv-alpha-01",
            5_000L, 0L, "TRY", state, "PSP-AUTH-pay-100",
            false, null, LocalDate.of(2026, 12, 5), NOW
        );
    }

    private static ContractWalletView sampleWalletView(WalletStatus status, long spent) {
        return new ContractWalletView(
            "wlt-100", TENANT, "ctr-100", "TR-EVC-000101", "veh-alpha-01", "drv-alpha-01",
            "grt-100", "mnd-100", 10_000L, 25_000L, spent, 25_000L - spent,
            "TRY", status, null, status == WalletStatus.REVOKED ? NOW : null, NOW
        );
    }

    @TestConfiguration
    static class FixedClockConfig {

        @Bean
        Clock fixedClock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }
}
