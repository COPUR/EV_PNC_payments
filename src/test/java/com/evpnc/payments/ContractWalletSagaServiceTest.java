package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.evpnc.payments.wallet.CaptureCompensatedException;
import com.evpnc.payments.wallet.CommandMetadata;
import com.evpnc.payments.wallet.ConsentRevokedException;
import com.evpnc.payments.wallet.ContractWalletSagaService;
import com.evpnc.payments.wallet.ContractWalletSagaService.CaptureCdrCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.PreAuthCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RefundCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RegisterWalletCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.ReleaseCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RevokeWalletCommand;
import com.evpnc.payments.wallet.ContractWalletView;
import com.evpnc.payments.wallet.OutboxEventRecord;
import com.evpnc.payments.wallet.PaymentHoldRecord;
import com.evpnc.payments.wallet.PspGatewayException;
import com.evpnc.payments.wallet.PspGatewayPort;
import com.evpnc.payments.wallet.SagaPaymentState;
import com.evpnc.payments.wallet.SpendCapExceededException;
import com.evpnc.payments.wallet.StubPspGatewayAdapter;
import com.evpnc.payments.wallet.WalletConflictException;
import com.evpnc.payments.wallet.WalletNotFoundException;
import com.evpnc.payments.wallet.WalletStatus;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class ContractWalletSagaServiceTest {

    private static final String TENANT_A = "cpo-tr-01";
    private static final String TENANT_B = "cpo-tr-02";
    private static final String TRACE = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    @Test
    void registerWalletIdempotentlyAndEmitCloudEventsOutbox() {
        var service = new ContractWalletSagaService(new StubPspGatewayAdapter(), fixedClock(T0));
        var cmd = defaultRegisterCmd("wlt-1", 10_000L, 25_000L, T0.plusSeconds(3600));

        var first = service.registerWallet(meta(TENANT_A, "idem-wlt-1"), cmd);
        var replay = service.registerWallet(meta(TENANT_A, "idem-wlt-1"), cmd);

        assertFalse(first.replayed());
        assertTrue(replay.replayed());
        assertEquals(first.result(), replay.result());
        assertEquals(WalletStatus.ACTIVE, first.result().status());
        assertEquals(25_000L, first.result().remainingDailyCapMinor());

        List<OutboxEventRecord> outbox = service.outboxSnapshot(TENANT_A);
        assertEquals(1, outbox.size());
        OutboxEventRecord ev = outbox.get(0);
        assertEquals("ev.payment.wallet-state-changed.v1", ev.topic());
        assertEquals("wlt-1", ev.partitionKey());
        assertEquals("ev.payment.contract-wallet-activated.v1", ev.headers().ceType());
        assertEquals(TRACE, ev.headers().traceparent());
        assertEquals("mnd-100", ev.headers().mandateId());
        assertEquals("pseudonymous", ev.headers().dataClass());
        assertEquals(TENANT_A, ev.headers().tenantId());
    }

    @Test
    void rejectsConflictingIdempotencyKeyOrInvalidCapsAndGeneratesTraceparentWhenOmitted() {
        var service = new ContractWalletSagaService(new StubPspGatewayAdapter(), fixedClock(T0));
        var cmd = defaultRegisterCmd("wlt-1", 10_000L, 25_000L, null);
        service.registerWallet(new CommandMetadata(TENANT_A, "idem-wlt-1", null, null), cmd);

        OutboxEventRecord generatedTraceEv = service.outboxSnapshot(TENANT_A).get(0);
        assertTrue(
            generatedTraceEv.headers().traceparent().matches("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")
        );
        assertFalse(generatedTraceEv.headers().correlationId().isBlank());

        var mismatched = defaultRegisterCmd("wlt-1", 12_000L, 25_000L, null);
        assertThrows(WalletConflictException.class,
            () -> service.registerWallet(meta(TENANT_A, "idem-wlt-1"), mismatched));

        var dupWalletNewIdem = defaultRegisterCmd("wlt-1", 10_000L, 25_000L, null);
        assertThrows(WalletConflictException.class,
            () -> service.registerWallet(meta(TENANT_A, "idem-wlt-other"), dupWalletNewIdem));

        var badCaps = defaultRegisterCmd("wlt-bad", 30_000L, 20_000L, null);
        assertThrows(IllegalArgumentException.class,
            () -> service.registerWallet(meta(TENANT_A, "idem-bad-1"), badCaps));

        var badPerTx = defaultRegisterCmd("wlt-bad2", 0L, 20_000L, null);
        assertThrows(IllegalArgumentException.class,
            () -> service.registerWallet(meta(TENANT_A, "idem-bad-2"), badPerTx));

        var alreadyExpired = defaultRegisterCmd("wlt-exp", 5_000L, 10_000L, T0.minusSeconds(1));
        assertThrows(IllegalArgumentException.class,
            () -> service.registerWallet(meta(TENANT_A, "idem-exp-1"), alreadyExpired));
    }

    @Test
    void enforcesPerTxAndDailySpendCapsAndFreesUnusedHoldOnCaptureOrRelease() {
        var clock = new MutableClock(T0);
        var service = new ContractWalletSagaService(new StubPspGatewayAdapter(), clock);
        service.registerWallet(meta(TENANT_A, "idem-wlt-cap"),
            defaultRegisterCmd("wlt-cap", 10_000L, 15_000L, null));

        assertThrows(SpendCapExceededException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-pre-over-tx"),
            "wlt-cap",
            new PreAuthCommand("pay-over-tx", "mnd-100", "sess-1", 10_001L, "TRY")
        ));

        var preAuthFirst = service.preAuthorize(meta(TENANT_A, "idem-pre-1"), "wlt-cap",
            new PreAuthCommand("pay-1", "mnd-100", "sess-1", 10_000L, "TRY"));
        var preAuthReplay = service.preAuthorize(meta(TENANT_A, "idem-pre-1"), "wlt-cap",
            new PreAuthCommand("pay-1", "mnd-100", "sess-1", 10_000L, "TRY"));
        assertTrue(preAuthReplay.replayed());
        assertEquals(preAuthFirst.result(), preAuthReplay.result());

        assertThrows(WalletConflictException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-pre-dup-payid"),
            "wlt-cap",
            new PreAuthCommand("pay-1", "mnd-100", "sess-1", 2_000L, "TRY")
        ));

        ContractWalletView afterFirstHold = service.getWallet(TENANT_A, "wlt-cap");
        assertEquals(10_000L, afterFirstHold.dailySpentMinor());
        assertEquals(5_000L, afterFirstHold.remainingDailyCapMinor());

        assertThrows(SpendCapExceededException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-pre-over-day"),
            "wlt-cap",
            new PreAuthCommand("pay-over-day", "mnd-100", "sess-2", 6_000L, "TRY")
        ));

        assertThrows(SpendCapExceededException.class, () -> service.captureFromCdr(
            meta(TENANT_A, "idem-cap-over"),
            "pay-1",
            new CaptureCdrCommand("cdr-over", 10_001L)
        ));

        service.captureFromCdr(meta(TENANT_A, "idem-cap-1"), "pay-1",
            new CaptureCdrCommand("cdr-1", 4_000L));
        var captureReplay = service.captureFromCdr(meta(TENANT_A, "idem-cap-1"), "pay-1",
            new CaptureCdrCommand("cdr-1", 4_000L));
        assertTrue(captureReplay.replayed());

        assertThrows(WalletConflictException.class, () -> service.releasePreAuthorization(
            meta(TENANT_A, "idem-rel-captured"),
            "pay-1",
            new ReleaseCommand("cannot_release_captured")
        ));

        ContractWalletView afterPartialCapture = service.getWallet(TENANT_A, "wlt-cap");
        assertEquals(4_000L, afterPartialCapture.dailySpentMinor());
        assertEquals(11_000L, afterPartialCapture.remainingDailyCapMinor());

        service.preAuthorize(meta(TENANT_A, "idem-pre-2"), "wlt-cap",
            new PreAuthCommand("pay-2", "mnd-100", "sess-2", 9_000L, "TRY"));
        service.releasePreAuthorization(meta(TENANT_A, "idem-rel-2"), "pay-2",
            new ReleaseCommand("session_cancelled"));
        var releaseReplay = service.releasePreAuthorization(meta(TENANT_A, "idem-rel-2"), "pay-2",
            new ReleaseCommand("session_cancelled"));
        assertTrue(releaseReplay.replayed());
        assertEquals(4_000L, service.getWallet(TENANT_A, "wlt-cap").dailySpentMinor());

        assertThrows(WalletConflictException.class, () -> service.captureFromCdr(
            meta(TENANT_A, "idem-cap-released"),
            "pay-2",
            new CaptureCdrCommand("cdr-2", 1_000L)
        ));

        clock.setInstant(T0.plusSeconds(86_400));
        assertEquals(0L, service.getWallet(TENANT_A, "wlt-cap").dailySpentMinor());
        assertEquals(15_000L, service.getWallet(TENANT_A, "wlt-cap").remainingDailyCapMinor());

        var afterTtl = service.preAuthorize(meta(TENANT_A, "idem-pre-1"), "wlt-cap",
            new PreAuthCommand("pay-day2", "mnd-100", "sess-3", 3_000L, "TRY"));
        assertFalse(afterTtl.replayed());
        assertNotEquals(preAuthFirst.result().paymentId(), afterTtl.result().paymentId());
    }

    @Test
    void revocationExpiryMandateMismatchAndCurrencyMismatchFailClosed() {
        var clock = new MutableClock(T0);
        var service = new ContractWalletSagaService(new StubPspGatewayAdapter(), clock);
        service.registerWallet(meta(TENANT_A, "idem-wlt-rev"),
            defaultRegisterCmd("wlt-rev", 10_000L, 25_000L, T0.plusSeconds(600)));

        assertThrows(ConsentRevokedException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-bad-mandate"),
            "wlt-rev",
            new PreAuthCommand("pay-bad-mnd", "mnd-wrong", "sess-1", 1_000L, "TRY")
        ));
        assertThrows(IllegalArgumentException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-bad-currency"),
            "wlt-rev",
            new PreAuthCommand("pay-bad-cur", "mnd-100", "sess-1", 1_000L, "EUR")
        ));

        var revoked = service.revokeWallet(meta(TENANT_A, "idem-revoke-1"), "wlt-rev",
            new RevokeWalletCommand("driver_revoked_consent"));
        assertEquals(WalletStatus.REVOKED, revoked.result().status());
        var revokeReplay = service.revokeWallet(meta(TENANT_A, "idem-revoke-1"), "wlt-rev",
            new RevokeWalletCommand("driver_revoked_consent"));
        assertTrue(revokeReplay.replayed());
        int outboxCountAfterRevoke = service.outboxSnapshot(TENANT_A).size();
        service.revokeWallet(meta(TENANT_A, "idem-revoke-2"), "wlt-rev",
            new RevokeWalletCommand("second_revocation_call"));
        assertEquals(outboxCountAfterRevoke, service.outboxSnapshot(TENANT_A).size());

        assertThrows(ConsentRevokedException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-pre-after-rev"),
            "wlt-rev",
            new PreAuthCommand("pay-after-rev", "mnd-100", "sess-1", 5_000L, "TRY")
        ));

        service.registerWallet(meta(TENANT_A, "idem-wlt-exp"),
            defaultRegisterCmd("wlt-exp", 10_000L, 25_000L, T0.plusSeconds(300)));
        clock.setInstant(T0.plusSeconds(300));
        var lateRegisterReplay = service.registerWallet(meta(TENANT_A, "idem-wlt-exp"),
            defaultRegisterCmd("wlt-exp", 10_000L, 25_000L, T0.plusSeconds(300)));
        assertTrue(lateRegisterReplay.replayed());
        assertThrows(ConsentRevokedException.class, () -> service.preAuthorize(
            meta(TENANT_A, "idem-pre-expired"),
            "wlt-exp",
            new PreAuthCommand("pay-expired", "mnd-100", "sess-2", 5_000L, "TRY")
        ));
    }

    @Test
    void pspCaptureFailureCompensatesByReleasingHoldAndEmittingDunningOutboxEvent() {
        AtomicBoolean failCapture = new AtomicBoolean(true);
        AtomicInteger releaseCalls = new AtomicInteger();
        PspGatewayPort psp = new StubPspGatewayAdapter() {
            @Override
            public String capture(String paymentId, String pspReference, long finalMinor, String currency) {
                if (failCapture.get()) {
                    throw new PspGatewayException("psp_timeout");
                }
                return super.capture(paymentId, pspReference, finalMinor, currency);
            }

            @Override
            public void release(String paymentId, String pspReference, String reason) {
                releaseCalls.incrementAndGet();
                super.release(paymentId, pspReference, reason);
            }
        };

        var service = new ContractWalletSagaService(psp, fixedClock(T0));
        service.registerWallet(meta(TENANT_A, "idem-wlt-comp"),
            defaultRegisterCmd("wlt-comp", 10_000L, 25_000L, null));
        service.preAuthorize(meta(TENANT_A, "idem-pre-comp"), "wlt-comp",
            new PreAuthCommand("pay-comp", "mnd-100", "sess-c", 8_000L, "TRY"));

        CaptureCompensatedException ex = assertThrows(CaptureCompensatedException.class,
            () -> service.captureFromCdr(meta(TENANT_A, "idem-cap-fail"), "pay-comp",
                new CaptureCdrCommand("cdr-comp", 7_500L)));
        assertTrue(ex.getMessage().contains("psp_timeout"));
        assertEquals(1, releaseCalls.get());

        PaymentHoldRecord record = service.getPayment(TENANT_A, "pay-comp");
        assertEquals(SagaPaymentState.COMPENSATED_RELEASED, record.state());
        assertEquals(0L, record.settledMinor());
        assertTrue(record.dunningRequired());
        assertEquals(0L, service.getWallet(TENANT_A, "wlt-comp").dailySpentMinor());

        OutboxEventRecord lastEvent = service.outboxSnapshot(TENANT_A)
            .get(service.outboxSnapshot(TENANT_A).size() - 1);
        assertEquals("ev.payment.payment-capture-compensated.v1", lastEvent.headers().ceType());
        JsonNode payload = MAPPER.readTree(lastEvent.payloadJson());
        assertEquals("COMPENSATED_RELEASED", payload.get("state").asString());
        assertTrue(payload.get("dunningRequired").asBoolean());

        // Retrying the 502 capture with identical Idempotency-Key + payload replays 502 instead of 409
        CaptureCompensatedException replayedEx = assertThrows(CaptureCompensatedException.class,
            () -> service.captureFromCdr(meta(TENANT_A, "idem-cap-fail"), "pay-comp",
                new CaptureCdrCommand("cdr-comp", 7_500L)));
        assertEquals(ex.getMessage(), replayedEx.getMessage());
        assertEquals(1, releaseCalls.get());

        // Retrying the same Idempotency-Key with a different payload still fails with 409 Conflict
        assertThrows(WalletConflictException.class,
            () -> service.captureFromCdr(meta(TENANT_A, "idem-cap-fail"), "pay-comp",
                new CaptureCdrCommand("cdr-comp-diff", 7_500L)));
    }

    @Test
    void releaseFailureDuringCaptureCompensationTransitionsToCompensationFailedWithoutStrandingHold() {
        PspGatewayPort psp = new StubPspGatewayAdapter() {
            @Override
            public String capture(String paymentId, String pspReference, long finalMinor, String currency) {
                throw new PspGatewayException("capture_timeout\nsecret_line");
            }

            @Override
            public void release(String paymentId, String pspReference, String reason) {
                throw new PspGatewayException("release_unavailable\r\nextra");
            }
        };

        var service = new ContractWalletSagaService(psp, fixedClock(T0));
        service.registerWallet(meta(TENANT_A, "idem-wlt-relfail"),
            defaultRegisterCmd("wlt-relfail", 10_000L, 25_000L, null));
        service.preAuthorize(meta(TENANT_A, "idem-pre-relfail"), "wlt-relfail",
            new PreAuthCommand("pay-relfail", "mnd-100", "sess-rf", 8_000L, "TRY"));

        CaptureCompensatedException first = assertThrows(CaptureCompensatedException.class,
            () -> service.captureFromCdr(meta(TENANT_A, "idem-cap-relfail"), "pay-relfail",
                new CaptureCdrCommand("cdr-relfail", 7_000L)));
        assertFalse(first.getMessage().contains("\n"));

        PaymentHoldRecord record = service.getPayment(TENANT_A, "pay-relfail");
        assertEquals(SagaPaymentState.COMPENSATION_FAILED, record.state());
        assertTrue(record.dunningRequired());
        assertFalse(record.compensationReason().contains("\n"));
        assertFalse(record.compensationReason().contains("\r"));
        assertEquals(0L, service.getWallet(TENANT_A, "wlt-relfail").dailySpentMinor());

        OutboxEventRecord lastEvent = service.outboxSnapshot(TENANT_A)
            .get(service.outboxSnapshot(TENANT_A).size() - 1);
        JsonNode payload = MAPPER.readTree(lastEvent.payloadJson());
        assertEquals("COMPENSATION_FAILED", payload.get("state").asString());
        assertTrue(payload.get("dunningRequired").asBoolean());

        CaptureCompensatedException replayed = assertThrows(CaptureCompensatedException.class,
            () -> service.captureFromCdr(meta(TENANT_A, "idem-cap-relfail"), "pay-relfail",
                new CaptureCdrCommand("cdr-relfail", 7_000L)));
        assertEquals(first.getMessage(), replayed.getMessage());
    }

    @Test
    void enforcesMultiTenantIsolationAndSemanticRefundRules() {
        var service = new ContractWalletSagaService(new StubPspGatewayAdapter(), fixedClock(T0));
        service.registerWallet(meta(TENANT_A, "idem-wlt-iso"),
            defaultRegisterCmd("wlt-iso", 10_000L, 25_000L, null));
        service.preAuthorize(meta(TENANT_A, "idem-pre-iso"), "wlt-iso",
            new PreAuthCommand("pay-iso", "mnd-100", "sess-iso", 8_000L, "TRY"));

        assertThrows(WalletNotFoundException.class, () -> service.getWallet(TENANT_B, "wlt-iso"));
        assertThrows(WalletNotFoundException.class, () -> service.getPayment(TENANT_B, "pay-iso"));
        assertThrows(WalletNotFoundException.class, () -> service.revokeWallet(
            meta(TENANT_B, "idem-rev-b"), "wlt-iso", new RevokeWalletCommand("cross_tenant")));
        assertThrows(WalletNotFoundException.class, () -> service.captureFromCdr(
            meta(TENANT_B, "idem-cap-b"), "pay-iso", new CaptureCdrCommand("cdr-b", 4_000L)));
        assertTrue(service.outboxSnapshot(TENANT_B).isEmpty());

        assertThrows(WalletConflictException.class, () -> service.refundCapturedPayment(
            meta(TENANT_A, "idem-ref-early"), "pay-iso", new RefundCommand("cannot_refund_auth")));

        service.captureFromCdr(meta(TENANT_A, "idem-cap-iso"), "pay-iso",
            new CaptureCdrCommand("cdr-iso", 6_500L));
        var refunded = service.refundCapturedPayment(meta(TENANT_A, "idem-ref-iso"), "pay-iso",
            new RefundCommand("cdr_credit_adjustment"));
        assertEquals(SagaPaymentState.REFUNDED, refunded.result().state());

        var replayRefund = service.refundCapturedPayment(meta(TENANT_A, "idem-ref-iso"), "pay-iso",
            new RefundCommand("cdr_credit_adjustment"));
        assertTrue(replayRefund.replayed());
        assertEquals(SagaPaymentState.REFUNDED, replayRefund.result().state());
    }

    private static RegisterWalletCommand defaultRegisterCmd(
        String walletId,
        long perTxCapMinor,
        long dailyCapMinor,
        Instant expiresAt
    ) {
        return new RegisterWalletCommand(
            walletId,
            "ctr-100",
            "TR-EVC-000101",
            "veh-alpha-01",
            "drv-alpha-01",
            "grt-100",
            "mnd-100",
            perTxCapMinor,
            dailyCapMinor,
            "TRY",
            expiresAt
        );
    }

    private static CommandMetadata meta(String tenantId, String idemKey) {
        return new CommandMetadata(tenantId, idemKey, "req-100", TRACE);
    }

    private static Clock fixedClock(Instant instant) {
        return Clock.fixed(instant, ZoneOffset.UTC);
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant initial) {
            this.instant = initial;
        }

        private void setInstant(Instant instant) {
            this.instant = instant;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
