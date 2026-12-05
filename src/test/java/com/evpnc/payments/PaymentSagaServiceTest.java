package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class PaymentSagaServiceTest {
    @Test
    void authorizeCaptureAndRefundIdempotentlyEmitCanonicalOutboxEvents() {
        PaymentSagaService svc = new PaymentSagaService();
        var auth1 = svc.authorize("pay-100", "drv-1", 50000L, "TRY");
        var auth2 = svc.authorize("pay-100", "drv-1", 50000L, "TRY");
        assertEquals(auth1, auth2);

        var cap = svc.captureFromCdr("pay-100", 34250L);
        assertEquals(PaymentSagaService.PaymentState.CAPTURED, cap.state());
        assertEquals(34250L, svc.captureFromCdr("pay-100", 34250L).minorAmount());

        var ref = svc.refund("pay-100");
        assertEquals(PaymentSagaService.PaymentState.REFUNDED, ref.state());
        assertEquals(3, svc.outboxSnapshot().size());
        assertEquals("ev.payment.payment-state-changed.v1", svc.outboxSnapshot().get(0).topic());
        assertEquals(
            List.of(
                PaymentSagaService.PaymentState.AUTHORIZED,
                PaymentSagaService.PaymentState.CAPTURED,
                PaymentSagaService.PaymentState.REFUNDED
            ),
            svc.outboxSnapshot().stream().map(PaymentSagaService.OutboxEvent::state).toList()
        );
    }

    @Test
    void rejectsInvalidAuthorizationInputs() {
        PaymentSagaService svc = new PaymentSagaService();
        assertThrows(IllegalArgumentException.class, () -> svc.authorize(null, "drv-1", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.authorize("   ", "drv-1", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.authorize("pay-zero", "drv-1", 0L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.authorize("pay-neg", "drv-1", -500L, "TRY"));
        assertTrue(svc.outboxSnapshot().isEmpty());
    }

    @Test
    void rejectsCaptureAbovePreAuth() {
        PaymentSagaService svc = new PaymentSagaService();
        svc.authorize("pay-200", "drv-2", 10000L, "TRY");
        assertThrows(IllegalArgumentException.class, () -> svc.captureFromCdr("pay-200", 15000L));
    }

    @Test
    void rejectsCaptureForUnknownPaymentOrNegativeAmount() {
        PaymentSagaService svc = new PaymentSagaService();
        assertThrows(IllegalStateException.class, () -> svc.captureFromCdr("pay-missing", 1000L));

        svc.authorize("pay-201", "drv-2", 10000L, "TRY");
        assertThrows(IllegalArgumentException.class, () -> svc.captureFromCdr("pay-201", -1L));
    }

    @Test
    void allowsBoundaryZeroAndFullPreAuthCapture() {
        PaymentSagaService svc = new PaymentSagaService();
        svc.authorize("pay-zero-cap", "drv-3", 10000L, "TRY");
        var zeroCap = svc.captureFromCdr("pay-zero-cap", 0L);
        assertEquals(PaymentSagaService.PaymentState.CAPTURED, zeroCap.state());
        assertEquals(0L, zeroCap.minorAmount());

        svc.authorize("pay-full-cap", "drv-3", 10000L, "TRY");
        var fullCap = svc.captureFromCdr("pay-full-cap", 10000L);
        assertEquals(PaymentSagaService.PaymentState.CAPTURED, fullCap.state());
        assertEquals(10000L, fullCap.minorAmount());
    }

    @Test
    void rejectsRefundWhenUnknownAuthorizedOrAlreadyRefunded() {
        PaymentSagaService svc = new PaymentSagaService();
        assertThrows(IllegalStateException.class, () -> svc.refund("pay-unknown"));

        svc.authorize("pay-300", "drv-4", 8000L, "TRY");
        assertThrows(IllegalStateException.class, () -> svc.refund("pay-300"));

        svc.captureFromCdr("pay-300", 8000L);
        svc.refund("pay-300");
        assertThrows(IllegalStateException.class, () -> svc.refund("pay-300"));
    }

    @Test
    void outboxSnapshotReturnsUnmodifiableCopy() {
        PaymentSagaService svc = new PaymentSagaService();
        svc.authorize("pay-400", "drv-5", 1000L, "TRY");
        List<PaymentSagaService.OutboxEvent> snapshot = svc.outboxSnapshot();
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
    }
}
