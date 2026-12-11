package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
    }

    @Test
    void rejectsCaptureAbovePreAuth() {
        PaymentSagaService svc = new PaymentSagaService();
        svc.authorize("pay-200", "drv-2", 10000L, "TRY");
        assertThrows(IllegalArgumentException.class, () -> svc.captureFromCdr("pay-200", 15000L));
        assertThrows(IllegalArgumentException.class, () -> svc.captureFromCdr("pay-200", -1L));
    }

    @Test
    void rejectsInvalidInputsAndIllegalTransitions() {
        PaymentSagaService svc = new PaymentSagaService();
        assertThrows(IllegalArgumentException.class, () -> svc.authorize(null, "drv-3", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.authorize(" ", "drv-3", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.authorize("pay-300", "drv-3", 0L, "TRY"));

        assertThrows(IllegalStateException.class, () -> svc.captureFromCdr("missing", 100L));
        assertThrows(IllegalStateException.class, () -> svc.refund("missing"));

        svc.authorize("pay-300", "drv-3", 5000L, "TRY");
        assertThrows(IllegalStateException.class, () -> svc.refund("pay-300"));
    }
}
