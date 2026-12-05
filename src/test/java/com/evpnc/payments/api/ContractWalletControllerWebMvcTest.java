package com.evpnc.payments.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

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
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(ContractWalletController.class)
class ContractWalletControllerWebMvcTest {

    private static final String TENANT = "cpo-tr-01";
    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final Instant NOW = Instant.parse("2026-12-05T10:00:00Z");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ContractWalletSagaService walletService;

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

        mockMvc.perform(post("/v1/contract-wallets")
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
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-wlt-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content(payload))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.walletId").value("wlt-100"));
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

        String preAuthBody = """
            {
              "paymentId": "pay-100",
              "mandateId": "mnd-100",
              "preAuthMinor": 12000,
              "currency": "TRY"
            }
            """;

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-cap-exceed")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().is(422))
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("spend_cap_exceeded"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-revoked")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isForbidden())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("consent_revoked"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-conflict")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isConflict())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("conflict"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/pre-auth")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-psp-down")
                .contentType(MediaType.APPLICATION_JSON)
                .content(preAuthBody))
            .andExpect(status().isBadGateway())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("psp_gateway_error"));

        mockMvc.perform(get("/v1/contract-wallets/wlt-missing")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isNotFound())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("resource_not_found"));

        mockMvc.perform(post("/v1/payments/pay-fail/capture")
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
        mockMvc.perform(post("/v1/contract-wallets")
                .header("X-Tenant-Id", TENANT)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("missing_required_header"));

        mockMvc.perform(post("/v1/contract-wallets")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-json")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{malformed"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(post("/v1/contract-wallets")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-dto")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{}"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("validation_failed"));

        mockMvc.perform(get("/v1/contract-wallets/wlt-100")
                .header("X-Tenant-Id", TENANT)
                .header("traceparent", "bad-traceparent"))
            .andExpect(status().isBadRequest())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
            .andExpect(jsonPath("$.code").value("invalid_request"));

        mockMvc.perform(post("/v1/contract-wallets")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-bad-ct")
                .contentType(MediaType.TEXT_PLAIN)
                .content("bad"))
            .andExpect(status().isUnsupportedMediaType())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));

        mockMvc.perform(delete("/v1/contract-wallets/wlt-100")
                .header("X-Tenant-Id", TENANT))
            .andExpect(status().isMethodNotAllowed())
            .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void listsPaymentOutboxRevokesReleasesAndRefundsCleanly() throws Exception {
        var event = new OutboxEventRecord(
            "ev.payment.payment-state-changed.v1",
            "pay-100",
            "PaymentPreAuthorized",
            5_000L,
            "TRY",
            false,
            null,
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

        mockMvc.perform(get("/v1/payments/outbox").header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.events[0].headers.mandateid").value("mnd-100"));

        mockMvc.perform(post("/v1/contract-wallets/wlt-100/revoke")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rev-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"driver_withdrew\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("REVOKED"));

        mockMvc.perform(get("/v1/payments/pay-100").header("X-Tenant-Id", TENANT))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("AUTHORIZED"))
            .andExpect(jsonPath("$.occurredDayUtc").doesNotExist());

        mockMvc.perform(post("/v1/payments/pay-100/release")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-rel-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"session_cancelled\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("RELEASED"));

        mockMvc.perform(post("/v1/payments/pay-100/refund")
                .header("X-Tenant-Id", TENANT)
                .header("Idempotency-Key", "idem-ref-100")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"reason\":\"cdr_credit\"}"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.state").value("REFUNDED"));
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
}
