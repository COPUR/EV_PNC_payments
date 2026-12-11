package com.evpnc.payments;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos.PaymentState;
import com.evpnc.payments.config.PaymentsConfiguration;
import com.evpnc.payments.outbox.OutboxRepository.OutboxEvent;
import com.evpnc.payments.outbox.OutboxRepository.OutboxStatus;
import com.evpnc.payments.outbox.OutboxSchemaMigrationRunner;
import com.evpnc.payments.outbox.PostgresOutboxRepository;
import com.evpnc.payments.store.PaymentRepository.PaymentAuthRecord;
import com.evpnc.payments.store.PostgresPaymentRepository;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PostgresRepositoriesTest {
    private static final Instant NOW = Instant.parse("2026-12-07T09:00:00Z");
    private static final Clock CLK = Clock.fixed(NOW, ZoneOffset.UTC);
    @Test
    void migrationAndPostgresOutboxAndPaymentReposExecuteSqlPathsSafely() {
        List<String> executed = new ArrayList<>(); AtomicInteger rsIdx = new AtomicInteger();
        AtomicReference<String> mode = new AtomicReference<>("AUTH");
        AtomicReference<SQLException> throwSql = new AtomicReference<>();
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class}, (px, m, a) -> {
                    if ("next".equals(m.getName())) { return rsIdx.getAndIncrement() == 0; }
                    if (!List.of("getObject", "getString", "getLong", "getInt", "getTimestamp")
                            .contains(m.getName())) { return null; }
                    String col = String.valueOf(a[0]); if ("SUMMARY".equals(mode.get())) {
                        return "status".equals(col) ? "PENDING" : ("cnt".equals(col) ? 2L : null); }
                    return switch (col) {
                        case "outbox_id", "event_id", "claim_token", "capture_id" -> UUID.randomUUID();
                        case "sequence_no", "aggregate_version", "version", "pre_auth_minor" -> 1000L;
                        case "captured_minor", "requested_minor", "daily_cap_minor" -> 150000L;
                        case "spent_minor" -> 39000L;
                        case "kafka_partition", "attempts", "max_attempts", "psp_attempt_count", "attempt_no" -> 1;
                        case "kafka_offset" -> 5L; case "producer_service" -> "payments";
                        case "aggregate_type" -> "PAYMENT"; case "currency" -> "TRY";
                        case "status" -> "PENDING"; case "state" -> "AUTHORIZED"; case "psp_status" -> "CAPTURED";
                        case "claimed_at", "lease_expires_at", "next_attempt_at", "published_at",
                                "created_at", "updated_at" -> Timestamp.from(NOW); default -> "val"; }; });
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class}, (px, m, a) -> {
                    if (throwSql.get() != null && ("executeUpdate".equals(m.getName())
                            || "executeQuery".equals(m.getName()))) { throw throwSql.get(); }
                    return switch (m.getName()) { case "executeQuery" -> { rsIdx.set(0); yield rs; }
                        case "executeUpdate" -> 1; default -> null; }; });
        Statement st = (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(),
                new Class<?>[] {Statement.class}, (px, m, a) -> "execute".equals(m.getName())
                        ? executed.add(String.valueOf(a[0])) : null);
        Array arr = (Array) Proxy.newProxyInstance(Array.class.getClassLoader(),
                new Class<?>[] {Array.class}, (px, m, a) -> null);
        Connection conn = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class}, (px, m, a) -> switch (m.getName()) {
                    case "getAutoCommit" -> true; case "createStatement" -> st; case "prepareStatement" -> ps;
                    case "createArrayOf" -> arr; case "isClosed" -> false; default -> null; });
        DataSource ds = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (px, m, a) -> "getConnection".equals(m.getName()) ? conn : null);
        OutboxSchemaMigrationRunner.migrate(ds); assertTrue(executed.size() >= 10);
        var outRepo = new PostgresOutboxRepository(ds, CLK); UUID evId = UUID.randomUUID();
        OutboxEvent ev = OutboxEvent.pending("payments", "t1", "PAYMENT", "p1", 1, "d1", evId, "PaymentStateChanged",
                "ev.payment.payment-state-changed.v1", "t1:p1", "{}", "{}", "c1", null, 0, NOW);
        assertTrue(outRepo.insertIdempotent(ev));
        assertEquals(1, outRepo.claimBatch(List.of("payments"), 5, Duration.ofSeconds(10), "w1", "tok").size());
        assertTrue(outRepo.markPublished(ev.outboxId(), "tok", 0, 1L, NOW));
        assertTrue(outRepo.markFailed(ev.outboxId(), "tok", "err", null));
        assertTrue(outRepo.releaseUnattemptedToPending(ev.outboxId(), "tok", NOW));
        assertEquals(1, outRepo.recoverInterruptedInFlight(List.of("payments"), "w1"));
        assertEquals(1, outRepo.findEvents("t1", List.of("payments"), "top",
                List.of(OutboxStatus.PENDING), "p1", "d1", 10).size()); mode.set("SUMMARY");
        assertEquals(2L, outRepo.getStatusSummary("t1", List.of("payments"), "p1", "d1").pendingCount());
        mode.set("AUTH"); var payRepo = new PostgresPaymentRepository(ds);
        var rec = new PaymentAuthRecord("t1", "p1", "d1", "c1", "e1", 1000L, null, "TRY", null, 0,
                PaymentState.AUTHORIZED, "p1", null, 1000L, NOW, NOW);
        assertNotNull(payRepo.insertAuthorization(rec)); assertTrue(payRepo.findByPaymentId("t1", "p1").isPresent());
        assertTrue(payRepo.findByIdempotencyKey("t1", "p1").isPresent());
        assertTrue(payRepo.findByCdrId("t1", "cdr1").isPresent());
        assertEquals(1, payRepo.findPayments("t1", "d1", "cdr1").size());
        assertEquals(1, payRepo.findAttempts("t1", "p1").size());
        assertEquals(39000L, payRepo.getDailySpend("t1", "d1", LocalDate.of(2026, 12, 7), 150000L).spentMinor());
        assertEquals(PaymentState.CAPTURED, payRepo.commitCapture("t1", "p1", "val", 1000L, 500L, "TRY", "k",
                LocalDate.of(2026, 12, 7), 150000L, NOW).state());
        assertEquals(PaymentState.RELEASED, payRepo.commitRelease("t1", "p1", "val", 1000L, 500L, "TRY", "k",
                NOW).state());
        assertEquals(PaymentState.CAPTURE_PENDING_RETRY, payRepo.recordCaptureTimeout("t1", "p1", "val", 1000L, 500L,
                "TRY", "k", NOW).state());
        payRepo.updateInvoiceId("t1", "p1", "GIB-p1", NOW); throwSql.set(new SQLException("dup", "23505"));
        assertEquals(409, assertThrows(PaymentApiException.class,
                () -> payRepo.insertAuthorization(rec)).status().value());
        var empty = new StaticListableBeanFactory().getBeanProvider(DataSource.class);
        assertThrows(IllegalStateException.class, () -> PaymentsConfiguration.requireDsIfNeeded(empty, true));
        var bf = new StaticListableBeanFactory(); bf.addBean("ds", ds); var cfg = new PaymentsConfiguration();
        assertTrue(cfg.outboxRepository(CLK, bf.getBeanProvider(DataSource.class), true)
                instanceof PostgresOutboxRepository);
        assertTrue(cfg.paymentRepository(bf.getBeanProvider(DataSource.class), true)
                instanceof PostgresPaymentRepository); }
}
