package com.evpnc.payments;

import com.evpnc.payments.api.PaymentApiException;
import com.evpnc.payments.api.PaymentDtos.FaultMode;
import com.evpnc.payments.client.PaymentIntegrationClients;
import com.evpnc.payments.outbox.InMemoryOutboxRepository;
import com.evpnc.payments.outbox.KafkaOutboxPublisher;
import com.evpnc.payments.outbox.OutboxPublisher;
import com.evpnc.payments.outbox.OutboxRelayService;
import com.evpnc.payments.outbox.OutboxRepository.OutboxEvent;
import com.evpnc.payments.outbox.OutboxRepository.OutboxStatus;
import com.evpnc.payments.outbox.OutboxSupport;
import com.evpnc.payments.psp.DryRunPspAdapter;
import com.evpnc.payments.psp.PaymentProviderPort;
import com.evpnc.payments.service.PaymentOrchestrationService;
import com.evpnc.payments.store.InMemoryPaymentRepository;
import com.evpnc.payments.store.PaymentRepository;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxAndPspUnitTest {
    private static final Clock CLK = Clock.fixed(Instant.parse("2026-12-07T09:00:00Z"), ZoneOffset.UTC);
    @Test
    void pspGuardsAndOutboxSupportCoverValidationBackoffAndTraceparent() {
        assertThrows(IllegalStateException.class, () -> new DryRunPspAdapter("live", "local", false, "", ""));
        assertThrows(IllegalStateException.class, () -> new DryRunPspAdapter("live", "local", false, "http://x", "k"));
        assertThrows(IllegalStateException.class, () -> new DryRunPspAdapter("bad", "local", false, "", ""));
        var prodPsp = new DryRunPspAdapter("dry-run", "production", true, "", "");
        assertEquals(403, assertThrows(PaymentApiException.class,
                () -> prodPsp.assertFaultModeAllowed(FaultMode.DECLINE)).status().value());
        var disPsp = new DryRunPspAdapter("dry-run", "local", false, "", "");
        assertEquals(403, assertThrows(PaymentApiException.class,
                () -> disPsp.assertFaultModeAllowed(FaultMode.TIMEOUT_ONCE)).status().value());
        assertEquals(OutboxSupport.forPaymentStateChanged("T1", "pay-1", 1, "authorized"),
                OutboxSupport.forPaymentStateChanged("t1", "pay-1", 1, "AUTHORIZED"));
        assertTrue(OutboxSupport.sanitizeError("https://user@host/p?secret=1\n").startsWith("https://host/p"));
        assertEquals(2000L, OutboxSupport.computeBackoffMs(3, 500L, 5000L));
        String tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        assertEquals(tp, OutboxSupport.resolveOrGenerateTraceparent(tp));
        assertTrue(OutboxSupport.resolveOrGenerateTraceparent("00-00000000000000000000000000000000-1111111111111111-01")
                .matches("^00-[0-9a-f]{32}-[0-9a-f]{16}-01$")); }
    @Test @SuppressWarnings("unchecked")
    void inMemoryOutboxKafkaPublisherAndRelayCoverFencingTailScanAndRecovery() {
        var repo = new InMemoryOutboxRepository(CLK);
        UUID e1 = OutboxSupport.forPaymentStateChanged("t1", "p1", 1, "AUTHORIZED");
        UUID e2 = OutboxSupport.forPaymentStateChanged("t1", "p1", 2, "CAPTURED");
        var ev1 = OutboxEvent.pending("payments", "t1", "PAYMENT", "p1", 1, "d1", e1, "PaymentStateChanged",
                "ev.payment.payment-state-changed.v1", "t1:p1", "{\"eventId\":\"" + e1 + "\"}", "{}", "c1", null, 2,
                CLK.instant()); assertTrue(repo.insertIdempotent(ev1)); assertFalse(repo.insertIdempotent(ev1));
        assertTrue(repo.insertIdempotent(OutboxEvent.pending("payments", "t1", "PAYMENT", "p1", 2, "d1", e2,
                "PaymentStateChanged", "ev.payment.payment-state-changed.v1", "t1:p1", "{}", "{}", "c2", null, 1,
                CLK.instant())));
        var claimed = repo.claimBatch(List.of("payments"), 10, Duration.ofSeconds(10), "w1", "tok1");
        assertEquals(1, claimed.size());
        assertFalse(repo.markPublished(claimed.get(0).outboxId(), "wrong", 0, 1L, CLK.instant()));
        assertTrue(repo.markFailed(claimed.get(0).outboxId(), "tok1", "err", CLK.instant()));
        assertEquals(1, repo.claimBatch(List.of("payments"), 10, Duration.ofSeconds(10), "w1", "tok2").size());
        assertTrue(repo.markFailed(claimed.get(0).outboxId(), "tok2", "err2", CLK.instant()));
        assertEquals(OutboxStatus.DEAD_LETTER, repo.findEvents("t1", List.of("payments"), null,
                List.of(OutboxStatus.DEAD_LETTER), "p1", "d1", 10).get(0).status());
        TopicPartition tp = new TopicPartition("ev.payment.payment-state-changed.v1", 0);
        AtomicInteger sends = new AtomicInteger();
        Producer<String, String> prod = (Producer<String, String>) Proxy.newProxyInstance(
                Producer.class.getClassLoader(), new Class<?>[] {Producer.class}, (px, m, a) -> "send".equals(
                        m.getName()) ? (sends.getAndIncrement() == 0
                        ? CompletableFuture.failedFuture(new ProducerFencedException("fenced"))
                        : CompletableFuture.completedFuture(new RecordMetadata(tp, 0L, 7, 0L, 0, 0))) : null);
        ConsumerRecord<String, String> crec = new ConsumerRecord<>(tp.topic(), 0, 7L, "t1:p1", "{}");
        crec.headers().add("ce_id", e2.toString().getBytes(StandardCharsets.UTF_8));
        Consumer<String, String> cons = (Consumer<String, String>) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(), new Class<?>[] {Consumer.class}, (px, m, a) -> switch (m.getName()) {
                    case "partitionsFor" -> List.of(new PartitionInfo(tp.topic(), 0, null, null, null));
                    case "beginningOffsets" -> Map.of(tp, 0L); case "endOffsets" -> Map.of(tp, 8L);
                    case "poll" -> new ConsumerRecords<>(Map.of(tp, List.of(crec)), Map.of());
                    case "position" -> 8L; default -> null; });
        ObjectMapper om = new ObjectMapper();
        var pub = new KafkaOutboxPublisher(om, "localhost:9092", "cid", 500, 500, 500, 500, 200,
                () -> prod, () -> cons);
        assertThrows(OutboxPublisher.OutboxPublishException.class, () -> pub.publish(claimed.get(0)));
        assertEquals(7L, pub.publish(claimed.get(0)).offset());
        assertEquals(7L, pub.findPublishedEvent(tp.topic(), "t1:p1", e2).orElseThrow().offset());
        var relay = new OutboxRelayService(repo, pub, CLK, List.of("payments"), true, 5000, 10, 10, 500, 5000);
        relay.onApplicationReady(); relay.pollOnceSafely();
        assertEquals(2L, relay.restart("t1", true).generation());
        OutboxEvent eT1 = OutboxEvent.pending("payments", "t1", "PAYMENT", "pt1", 1, "d1", UUID.randomUUID(),
                "PaymentStateChanged", tp.topic(), "t1:pt1", "{}", "{}", "c1", null, 0, CLK.instant());
        OutboxEvent eT2 = OutboxEvent.pending("payments", "t2", "PAYMENT", "pt2", 1, "d2", UUID.randomUUID(),
                "PaymentStateChanged", tp.topic(), "t2:pt2", "{}", "{}", "c2", null, 0, CLK.instant());
        repo.insertIdempotent(eT1); repo.insertIdempotent(eT2);
        assertEquals(1, relay.pause("t1").pendingCount());
        relay.pollOnceSafely();
        assertEquals(1L, relay.getStatus("t1", null, null).pendingCount());
        assertEquals(0L, relay.getStatus("t2", null, null).pendingCount());
        repo.insertIdempotent(OutboxEvent.pending("payments", "t2", "PAYMENT", "pt3", 1, "d2", UUID.randomUUID(),
                "PaymentStateChanged", tp.topic(), "t2:pt3", "{}", "{}", "c3", null, 0, CLK.instant()));
        assertEquals(1, relay.flush("t1", 10).publishedCount());
        assertEquals(1L, relay.getStatus("t2", null, null).pendingCount());
        relay.shutdown();
        assertEquals("STOPPED", relay.restart("t1", true).relayState()); pub.close();
        var tp1 = new TopicPartition(tp.topic(), 1);
        var recUnsort = new ConsumerRecord<>(tp.topic(), 0, 9L, "k", "{}");
        recUnsort.headers().add("ce_id", e2.toString().getBytes(StandardCharsets.UTF_8));
        Consumer<String, String> consUnsort = (Consumer<String, String>) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(), new Class<?>[] {Consumer.class}, (px, m, a) -> switch (m.getName()) {
                    case "partitionsFor" -> List.of(new PartitionInfo(tp.topic(), 1, null, null, null),
                            new PartitionInfo(tp.topic(), 0, null, null, null));
                    case "beginningOffsets" -> Map.of(tp, 0L, tp1, 0L); case "endOffsets" -> Map.of(tp, 10L, tp1, 0L);
                    case "poll" -> new ConsumerRecords<>(Map.of(tp, List.of(recUnsort)), Map.of());
                    case "position" -> 10L; default -> null; });
        try (var pub2 = new KafkaOutboxPublisher(om, "localhost:9092", "cid2", 500, 500, 500, 500, 200,
                () -> prod, () -> consUnsort)) {
            for (int i = 0; i < 16; i++) {
                String k = "key-" + i;
                if (org.apache.kafka.common.utils.Utils.toPositive(
                        org.apache.kafka.common.utils.Utils.murmur2(k.getBytes(StandardCharsets.UTF_8))) % 2 == 0) {
                    assertEquals(9L, pub2.findPublishedEvent(tp.topic(), k, e2).orElseThrow().offset()); break; } } }
        assertTrue(PaymentRepository.exceedsCap(Long.MAX_VALUE - 5, 10, Long.MAX_VALUE));
        AtomicInteger releases = new AtomicInteger();
        PaymentProviderPort spyPsp = new DryRunPspAdapter("dry-run", "local", false, "", "") {
            @Override public ReleaseResult release(ReleaseCommand c) {
                releases.incrementAndGet(); return super.release(c); }
        };
        var failingRepo = new InMemoryPaymentRepository() {
            @Override public synchronized PaymentAuthRecord commitCapture(String t, String id, String c, long v,
                    long f, String cu, String ik, java.time.LocalDate d, long cap, Instant n) {
                throw new IllegalStateException("Simulated DB fail"); }
        };
        var svcComp = new PaymentOrchestrationService(failingRepo, repo, spyPsp,
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        svcComp.authorize("t1", "ik-comp", "c1", null, null,
                new com.evpnc.payments.api.PaymentDtos.AuthorizePaymentRequest("p-comp", "d1", "c1", "E1", null,
                        null, 1000L, "TRY", null));
        assertThrows(IllegalStateException.class, () -> svcComp.captureCdr("t1", "c1", null, null,
                new com.evpnc.payments.api.PaymentDtos.CaptureCdrRequest("p-comp", "cdr-comp", "d1", null, null,
                        500L, "TRY", null)));
        assertEquals(1, releases.get());
        var svcRetry = new PaymentOrchestrationService(new InMemoryPaymentRepository(), repo,
                new DryRunPspAdapter("dry-run", "local", true, "", ""),
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        svcRetry.authorize("t1", "ik-ret", "c1", null, null,
                new com.evpnc.payments.api.PaymentDtos.AuthorizePaymentRequest("p-ret", "d1", "c1", "E1", null,
                        null, 5000L, "TRY", null));
        assertEquals(504, assertThrows(PaymentApiException.class, () -> svcRetry.captureCdr("t1", "c1", null, null,
                new com.evpnc.payments.api.PaymentDtos.CaptureCdrRequest("p-ret", "cdr-ret", "d1", null, null,
                        1000L, "TRY", "TIMEOUT_ONCE"))).status().value());
        assertEquals(409, assertThrows(PaymentApiException.class, () -> svcRetry.captureCdr("t1", "c1", null, null,
                new com.evpnc.payments.api.PaymentDtos.CaptureCdrRequest("p-ret", "cdr-ret", "d1", null, null,
                        900L, "TRY", null))).status().value());
        releases.set(0);
        AtomicInteger preAuths = new AtomicInteger();
        PaymentProviderPort spyAuthPsp = new DryRunPspAdapter("dry-run", "local", false, "", "") {
            @Override public PreAuthResult preAuthorize(PreAuthCommand c) {
                preAuths.incrementAndGet(); return super.preAuthorize(c); }
            @Override public ReleaseResult release(ReleaseCommand c) {
                releases.incrementAndGet(); return super.release(c); }
        };
        var reqDup = new com.evpnc.payments.api.PaymentDtos.AuthorizePaymentRequest(
                "p-dup", "d1", "c1", "E1", null, null, 1000L, "TRY", null);
        var dupAuthRepo = new InMemoryPaymentRepository() {
            @Override public synchronized PaymentAuthRecord insertAuthorization(PaymentAuthRecord r) {
                throw new PaymentApiException(org.springframework.http.HttpStatus.CONFLICT,
                        "PAYMENT_ALREADY_EXISTS", "Already exists"); }
        };
        var svcDup = new PaymentOrchestrationService(dupAuthRepo, repo, spyAuthPsp,
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        assertEquals(409, assertThrows(PaymentApiException.class, () -> svcDup.authorize(
                "t1", "ik-dup", "c1", null, null, reqDup)).status().value());
        assertEquals(0, releases.get());
        var uniqCommitRepo = new InMemoryPaymentRepository() {
            @Override public synchronized PaymentAuthRecord insertAuthorization(PaymentAuthRecord r) {
                super.insertAuthorization(r);
                throw new PaymentApiException(org.springframework.http.HttpStatus.CONFLICT, "UNIQUE_CONFLICT", "dup");
            }
        };
        var svcUniq = new PaymentOrchestrationService(uniqCommitRepo, repo, spyAuthPsp,
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        var uniqRes = svcUniq.authorize("t1", "ik-uniq", "c1", null, null, reqDup);
        assertFalse(uniqRes.created()); assertTrue(uniqRes.response().idempotentReplay());
        assertEquals(0, releases.get());
        var failAuthRepo = new InMemoryPaymentRepository() {
            @Override public synchronized PaymentAuthRecord insertAuthorization(PaymentAuthRecord r) {
                throw new IllegalStateException("Simulated auth DB fail"); }
        };
        var svcFailAuth = new PaymentOrchestrationService(failAuthRepo, repo, spyAuthPsp,
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        assertThrows(IllegalStateException.class, () -> svcFailAuth.authorize(
                "t1", "ik-fail", "c1", null, null, reqDup));
        assertEquals(1, releases.get());
        preAuths.set(0);
        AtomicInteger keyCalls = new AtomicInteger();
        var committed = new PaymentRepository.PaymentAuthRecord("t1", "p-dup", "d1", "c1", "E1", 1000L, null,
                "TRY", null, 0, com.evpnc.payments.api.PaymentDtos.PaymentState.AUTHORIZED, "ik-lock", null, 1L,
                CLK.instant(), CLK.instant());
        var lockedHitRepo = new InMemoryPaymentRepository() {
            @Override public synchronized java.util.Optional<PaymentAuthRecord> findByIdempotencyKey(
                    String t, String ik) {
                return keyCalls.getAndIncrement() == 0
                        ? java.util.Optional.empty() : java.util.Optional.of(committed); }
        };
        var svcLocked = new PaymentOrchestrationService(lockedHitRepo, repo, spyAuthPsp,
                new PaymentIntegrationClients("", "", om, 500L, true), om, CLK, null, "", 150000L, "", 1, 1L, 0);
        var lockRes = svcLocked.authorize("t1", "ik-lock", "c1", null, null, reqDup);
        assertFalse(lockRes.created()); assertTrue(lockRes.response().idempotentReplay());
        assertEquals(0, preAuths.get()); }
}
