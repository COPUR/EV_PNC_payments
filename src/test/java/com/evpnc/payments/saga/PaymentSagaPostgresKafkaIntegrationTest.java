package com.evpnc.payments.saga;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest
@Testcontainers
@Import(PaymentSagaPostgresKafkaIntegrationTest.TestPspConfig.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PaymentSagaPostgresKafkaIntegrationTest {

    private static final int KAFKA_HOST_PORT = findFreePort();

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(
        DockerImageName.parse("postgres:17-alpine")
    );

    @Container
    static final KafkaContainer KAFKA = createKafkaContainer(KAFKA_HOST_PORT);

    @Autowired
    private PersistentPaymentSagaService sagaService;

    @Autowired
    private PaymentOutboxRelay outboxRelay;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private RecordingPspGateway pspGateway;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.sql.init.mode", () -> "always");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
        registry.add("spring.kafka.producer.retries", () -> "1");
        registry.add("spring.kafka.producer.properties.max.block.ms", () -> "3000");
        registry.add("spring.kafka.producer.properties.request.timeout.ms", () -> "2000");
        registry.add("spring.kafka.producer.properties.delivery.timeout.ms", () -> "3500");
        registry.add("spring.kafka.producer.properties.reconnect.backoff.ms", () -> "100");
        registry.add("spring.kafka.producer.properties.reconnect.backoff.max.ms", () -> "500");
        registry.add("spring.kafka.producer.properties.metadata.max.age.ms", () -> "2000");
        registry.add("spring.kafka.consumer.properties.reconnect.backoff.ms", () -> "100");
        registry.add("spring.kafka.consumer.properties.reconnect.backoff.max.ms", () -> "500");
        registry.add("spring.kafka.consumer.properties.metadata.max.age.ms", () -> "2000");
        registry.add("payments.saga.outbox-publish-timeout-ms", () -> "3500");
        registry.add("payments.saga.outbox-poll-delay-ms", () -> "500");
    }

    @BeforeEach
    void clearFailureTriggers() {
        pspGateway.clearFailureTriggers();
    }

    @Test
    @Order(1)
    void preAuthCaptureRefundAndOutboxAtomicityRollBackOnPspFailure() {
        pspGateway.failNextPreAuthFor("pay-rollback-auth");
        assertThrows(
            IllegalStateException.class,
            () -> sagaService.authorize("pay-rollback-auth", "drv-rb-1", 25000L, "TRY")
        );
        assertTrue(sagaService.findById("pay-rollback-auth").isEmpty());
        assertTrue(sagaService.findOutboxEvents("pay-rollback-auth").isEmpty());

        PaymentSagaRecord auth1 = sagaService.authorize("pay-atomic-1", "drv-atomic-1", 50000L, "TRY");
        PaymentSagaRecord auth2 = sagaService.authorize("pay-atomic-1", "drv-atomic-1", 50000L, "TRY");
        assertEquals(PaymentState.AUTHORIZED, auth1.state());
        assertEquals(auth1.paymentId(), auth2.paymentId());
        assertEquals(1, pspGateway.preAuthCount("pay-atomic-1"));
        assertEquals(1, sagaService.findOutboxEvents("pay-atomic-1").size());

        pspGateway.failNextCaptureFor("pay-atomic-1");
        assertThrows(
            IllegalStateException.class,
            () -> sagaService.captureFromCdr("ce-atomic-cap-1", "pay-atomic-1", 32500L)
        );
        PaymentSagaRecord afterFailedCapture = sagaService.findById("pay-atomic-1").orElseThrow();
        assertEquals(PaymentState.AUTHORIZED, afterFailedCapture.state());
        assertEquals(0, afterFailedCapture.pspCaptureCount());
        assertEquals(0L, sagaService.countProcessedMessages("pay-atomic-1"));
        assertEquals(1, sagaService.findOutboxEvents("pay-atomic-1").size());

        PaymentSagaRecord captured = sagaService.captureFromCdr("ce-atomic-cap-1", "pay-atomic-1", 32500L);
        assertEquals(PaymentState.CAPTURED, captured.state());
        assertEquals(32500L, captured.capturedMinor());
        assertEquals(1, captured.pspCaptureCount());
        assertEquals(1, pspGateway.captureCount("pay-atomic-1"));

        PaymentSagaRecord refunded1 = sagaService.refund("pay-atomic-1");
        PaymentSagaRecord refunded2 = sagaService.refund("pay-atomic-1");
        assertEquals(PaymentState.REFUNDED, refunded1.state());
        assertEquals(PaymentState.REFUNDED, refunded2.state());
        assertEquals(1, pspGateway.refundCount("pay-atomic-1"));

        outboxRelay.relayPending();
        awaitUntil(Duration.ofSeconds(15), () -> sagaService.countPendingOutboxEvents() == 0L);
        List<OutboxEventRecord> outbox = sagaService.findOutboxEvents("pay-atomic-1");
        assertEquals(3, outbox.size());
        for (OutboxEventRecord event : outbox) {
            assertEquals(PersistentPaymentSagaService.OUTBOX_STATUS_PUBLISHED, event.status());
            assertNotNull(event.publishedAt());
        }

        List<ConsumerRecord<String, String>> kafkaEvents = consumeStateEventsFor("pay-atomic-1", 3);
        assertEquals(3, kafkaEvents.size());
        assertEquals(
            List.of(PaymentState.AUTHORIZED, PaymentState.CAPTURED, PaymentState.REFUNDED),
            stateSequence(kafkaEvents)
        );
        for (ConsumerRecord<String, String> rec : kafkaEvents) {
            assertEquals("1.0", headerValue(rec, PaymentOutboxRelay.HEADER_CE_SPECVERSION));
            assertEquals(
                PaymentSagaMessagingConfig.TOPIC_PAYMENT_STATE_CHANGED,
                headerValue(rec, PaymentOutboxRelay.HEADER_CE_TYPE)
            );
            assertEquals(PaymentOutboxRelay.CE_SOURCE, headerValue(rec, PaymentOutboxRelay.HEADER_CE_SOURCE));
            assertNotNull(headerValue(rec, PaymentOutboxRelay.HEADER_CE_ID));
        }
    }

    @Test
    @Order(2)
    void duplicateCdrDeliveryDoesNotDoubleCaptureOrEmitDuplicateOutboxEvents() throws Exception {
        sagaService.authorize("pay-dup-1", "drv-dup-1", 40000L, "TRY");
        sagaService.authorize("pay-dup-sentinel", "drv-dup-2", 20000L, "TRY");
        outboxRelay.relayPending();

        sendCdrEvent("ce-dup-same", "pay-dup-1", 27500L);
        sendCdrEvent("ce-dup-same", "pay-dup-1", 27500L);
        sendCdrEvent("ce-dup-different", "pay-dup-1", 27500L);
        sendCdrEvent(null, "pay-dup-1", 27500L);
        sendCdrEvent("ce-dup-sentinel", "pay-dup-sentinel", 12000L);

        awaitUntil(
            Duration.ofSeconds(30),
            () -> sagaService.findById("pay-dup-sentinel")
                .map(rec -> rec.state() == PaymentState.CAPTURED)
                .orElse(false)
        );
        awaitUntil(Duration.ofSeconds(15), () -> sagaService.countPendingOutboxEvents() == 0L);

        PaymentSagaRecord record = sagaService.findById("pay-dup-1").orElseThrow();
        assertEquals(PaymentState.CAPTURED, record.state());
        assertEquals(27500L, record.capturedMinor());
        assertEquals(1, record.pspCaptureCount());
        assertEquals(1, pspGateway.captureCount("pay-dup-1"));

        List<OutboxEventRecord> outbox = sagaService.findOutboxEvents("pay-dup-1");
        assertEquals(2, outbox.size());
        assertEquals(PaymentState.AUTHORIZED, outbox.get(0).paymentState());
        assertEquals(PaymentState.CAPTURED, outbox.get(1).paymentState());
        assertEquals(PersistentPaymentSagaService.OUTBOX_STATUS_PUBLISHED, outbox.get(1).status());

        List<ConsumerRecord<String, String>> kafkaEvents = consumeStateEventsFor("pay-dup-1", 2);
        assertEquals(List.of(PaymentState.AUTHORIZED, PaymentState.CAPTURED), stateSequence(kafkaEvents));
    }

    @Test
    @Order(3)
    void sagaSurvivesKafkaBrokerRestartWithoutLostOutboxEventsOrDoubleCapture() throws Exception {
        sagaService.authorize("pay-pre-restart", "drv-r-1", 30000L, "TRY");
        outboxRelay.relayPending();
        sendCdrEvent("ce-pre-restart", "pay-pre-restart", 18000L);
        awaitUntil(
            Duration.ofSeconds(30),
            () -> sagaService.findById("pay-pre-restart")
                .map(rec -> rec.state() == PaymentState.CAPTURED)
                .orElse(false)
        );
        awaitUntil(Duration.ofSeconds(15), () -> sagaService.countPendingOutboxEvents() == 0L);

        try {
            dockerClient().stopContainerCmd(KAFKA.getContainerId()).exec();
            awaitUntil(Duration.ofSeconds(20), () -> !isKafkaContainerRunning());

            sagaService.authorize("pay-during-outage", "drv-r-2", 60000L, "TRY");
            sagaService.captureFromCdr("ce-outage-1", "pay-during-outage", 41000L);

            int publishedDuringOutage = outboxRelay.relayPending();
            assertEquals(0, publishedDuringOutage);

            List<OutboxEventRecord> pendingRows = sagaService.findOutboxEvents("pay-during-outage");
            assertEquals(2, pendingRows.size());
            assertEquals(PersistentPaymentSagaService.OUTBOX_STATUS_PENDING, pendingRows.get(0).status());
            assertTrue(pendingRows.get(0).attempts() >= 1);
            assertEquals(PersistentPaymentSagaService.OUTBOX_STATUS_PENDING, pendingRows.get(1).status());
        } finally {
            ensureKafkaBrokerRunning();
        }

        // Scheduled outbox poller automatically drains rows created during the broker outage.
        awaitUntil(Duration.ofSeconds(45), () -> sagaService.countPendingOutboxEvents() == 0L);

        List<OutboxEventRecord> relayedOutageRows = sagaService.findOutboxEvents("pay-during-outage");
        assertEquals(2, relayedOutageRows.size());
        for (OutboxEventRecord row : relayedOutageRows) {
            assertEquals(PersistentPaymentSagaService.OUTBOX_STATUS_PUBLISHED, row.status());
            assertNotNull(row.publishedAt());
        }

        sagaService.authorize("pay-post-restart", "drv-r-3", 35000L, "TRY");
        sendCdrEvent("ce-outage-1", "pay-during-outage", 41000L);
        sendCdrEvent("ce-outage-dup-after-restart", "pay-during-outage", 41000L);
        sendCdrEvent("ce-post-restart-1", "pay-post-restart", 19500L);

        awaitUntil(
            Duration.ofSeconds(45),
            () -> sagaService.findById("pay-post-restart")
                .map(rec -> rec.state() == PaymentState.CAPTURED)
                .orElse(false)
        );
        awaitUntil(Duration.ofSeconds(15), () -> sagaService.countPendingOutboxEvents() == 0L);

        PaymentSagaRecord preRestartSaga = sagaService.findById("pay-pre-restart").orElseThrow();
        assertEquals(PaymentState.CAPTURED, preRestartSaga.state());
        assertEquals(1, preRestartSaga.pspCaptureCount());
        assertEquals(1, pspGateway.captureCount("pay-pre-restart"));

        PaymentSagaRecord outageSaga = sagaService.findById("pay-during-outage").orElseThrow();
        assertEquals(PaymentState.CAPTURED, outageSaga.state());
        assertEquals(1, outageSaga.pspCaptureCount());
        assertEquals(1, pspGateway.captureCount("pay-during-outage"));
        assertEquals(2, sagaService.findOutboxEvents("pay-during-outage").size());

        PaymentSagaRecord postRestartSaga = sagaService.findById("pay-post-restart").orElseThrow();
        assertEquals(PaymentState.CAPTURED, postRestartSaga.state());
        assertEquals(19500L, postRestartSaga.capturedMinor());
        assertEquals(1, postRestartSaga.pspCaptureCount());
        assertEquals(1, pspGateway.captureCount("pay-post-restart"));

        List<PaymentState> expectedFlow = List.of(PaymentState.AUTHORIZED, PaymentState.CAPTURED);
        assertEquals(expectedFlow, stateSequence(consumeStateEventsFor("pay-pre-restart", 2)));
        assertEquals(expectedFlow, stateSequence(consumeStateEventsFor("pay-during-outage", 2)));
        assertEquals(expectedFlow, stateSequence(consumeStateEventsFor("pay-post-restart", 2)));
    }

    @Test
    @Order(4)
    void enforcesValidationAndStateTransitionGuards() {
        assertThrows(IllegalArgumentException.class, () -> sagaService.authorize(null, "drv-g", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> sagaService.authorize("pay-g-0", " ", 1000L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> sagaService.authorize("pay-g-0", "drv-g", 1000L, ""));
        assertThrows(IllegalArgumentException.class, () -> sagaService.authorize("pay-g-0", "drv-g", 0L, "TRY"));

        assertThrows(IllegalArgumentException.class, () -> sagaService.captureFromCdr(" ", "pay-g-1", 100L));
        assertThrows(IllegalArgumentException.class, () -> sagaService.captureFromCdr("ce-g-0", "", 100L));
        assertThrows(IllegalStateException.class, () -> sagaService.captureFromCdr("ce-g-missing", "missing", 100L));

        assertThrows(IllegalArgumentException.class, () -> sagaService.refund(" "));
        assertThrows(IllegalStateException.class, () -> sagaService.refund("missing"));

        sagaService.authorize("pay-g-1", "drv-g-1", 10000L, "TRY");
        assertThrows(IllegalStateException.class, () -> sagaService.refund("pay-g-1"));
        assertThrows(
            IllegalArgumentException.class,
            () -> sagaService.captureFromCdr("ce-g-neg", "pay-g-1", -1L)
        );
        assertThrows(
            IllegalArgumentException.class,
            () -> sagaService.captureFromCdr("ce-g-high", "pay-g-1", 10001L)
        );

        sagaService.captureFromCdr("ce-g-ok", "pay-g-1", 8000L);
        sagaService.refund("pay-g-1");
        assertThrows(
            IllegalStateException.class,
            () -> sagaService.captureFromCdr("ce-g-after-refund", "pay-g-1", 8000L)
        );

        NoOpPspGateway noOp = new NoOpPspGateway();
        noOp.preAuthorize("pay-noop", "drv-noop", 100L, "TRY");
        noOp.capture("pay-noop", 100L, "TRY");
        noOp.refund("pay-noop", 100L, "TRY");
    }

    private void sendCdrEvent(String ceId, String paymentId, long finalCdrMinor) throws Exception {
        String payload = objectMapper.writeValueAsString(new CdrReceivedPayload(paymentId, finalCdrMinor));
        ProducerRecord<String, String> record = new ProducerRecord<>(
            PaymentSagaMessagingConfig.TOPIC_CDR_RECEIVED,
            paymentId,
            payload
        );
        if (ceId != null) {
            record.headers().add(new RecordHeader(
                PaymentOutboxRelay.HEADER_CE_ID,
                ceId.getBytes(StandardCharsets.UTF_8)
            ));
        }
        kafkaTemplate.send(record).get(10L, TimeUnit.SECONDS);
    }

    private List<ConsumerRecord<String, String>> consumeStateEventsFor(String paymentId, int expectedCount) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "payments-it-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        Instant deadline = Instant.now().plusSeconds(30L);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(PaymentSagaMessagingConfig.TOPIC_PAYMENT_STATE_CHANGED));
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300L));
                for (ConsumerRecord<String, String> record : records) {
                    if (paymentId.equals(record.key())) {
                        matched.add(record);
                    }
                }
                Set<TopicPartition> assignment = consumer.assignment();
                if (matched.size() >= expectedCount && !assignment.isEmpty() && caughtUpToEnd(consumer, assignment)) {
                    ConsumerRecords<String, String> trailing = consumer.poll(Duration.ofMillis(300L));
                    for (ConsumerRecord<String, String> record : trailing) {
                        if (paymentId.equals(record.key())) {
                            matched.add(record);
                        }
                    }
                    break;
                }
            }
        }
        return matched;
    }

    private List<PaymentState> stateSequence(List<ConsumerRecord<String, String>> records) {
        return records.stream()
            .map(rec -> objectMapper.readValue(rec.value(), PaymentStateChangedPayload.class).state())
            .toList();
    }

    private static boolean caughtUpToEnd(KafkaConsumer<String, String> consumer, Set<TopicPartition> assignment) {
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assignment);
        for (TopicPartition partition : assignment) {
            long endOffset = endOffsets.getOrDefault(partition, 0L);
            if (consumer.position(partition) < endOffset) {
                return false;
            }
        }
        return true;
    }

    private void ensureKafkaBrokerRunning() {
        if (!isKafkaContainerRunning()) {
            dockerClient().startContainerCmd(KAFKA.getContainerId()).exec();
        }
        awaitUntil(Duration.ofSeconds(45), this::isKafkaBrokerReady);
    }

    private boolean isKafkaContainerRunning() {
        Boolean running = dockerClient()
            .inspectContainerCmd(KAFKA.getContainerId())
            .exec()
            .getState()
            .getRunning();
        return Boolean.TRUE.equals(running);
    }

    private static DockerClient dockerClient() {
        return DockerClientFactory.lazyClient();
    }

    private boolean isKafkaBrokerReady() {
        if (!isKafkaContainerRunning()) {
            return false;
        }
        Map<String, Object> config = Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
            AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000,
            AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000
        );
        try (AdminClient admin = AdminClient.create(config)) {
            return !admin.describeCluster().nodes().get(3L, TimeUnit.SECONDS).isEmpty();
        } catch (Exception ex) {
            return false;
        }
    }

    private static String headerValue(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void awaitUntil(Duration timeout, BooleanSupplier condition) {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(150L);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while awaiting condition", ex);
            }
        }
        assertTrue(condition.getAsBoolean(), "Condition not satisfied within " + timeout);
    }

    private static KafkaContainer createKafkaContainer(int hostPort) {
        KafkaContainer container = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.0"));
        int containerPort = container.getExposedPorts().isEmpty() ? 9092 : container.getExposedPorts().getFirst();
        return container.withCreateContainerCmdModifier(cmd -> {
            HostConfig hostConfig = cmd.getHostConfig() != null ? cmd.getHostConfig() : new HostConfig();
            cmd.withHostConfig(hostConfig.withPortBindings(
                new PortBinding(Ports.Binding.bindPort(hostPort), new ExposedPort(containerPort))
            ));
        });
    }

    private static int findFreePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (IOException ex) {
            throw new IllegalStateException("Unable to allocate free local port for Kafka container", ex);
        }
    }

    @TestConfiguration
    static class TestPspConfig {

        @Bean
        @Primary
        RecordingPspGateway recordingPspGateway() {
            return new RecordingPspGateway();
        }
    }

    static class RecordingPspGateway implements PspGateway {

        private final Map<String, AtomicInteger> preAuthCounts = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> captureCounts = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> refundCounts = new ConcurrentHashMap<>();
        private final Set<String> failNextPreAuth = ConcurrentHashMap.newKeySet();
        private final Set<String> failNextCapture = ConcurrentHashMap.newKeySet();

        @Override
        public void preAuthorize(String paymentId, String driverRef, long preAuthMinor, String currency) {
            if (failNextPreAuth.remove(paymentId)) {
                throw new IllegalStateException("Simulated PSP pre-auth outage for " + paymentId);
            }
            preAuthCounts.computeIfAbsent(paymentId, key -> new AtomicInteger()).incrementAndGet();
        }

        @Override
        public void capture(String paymentId, long finalCdrMinor, String currency) {
            if (failNextCapture.remove(paymentId)) {
                throw new IllegalStateException("Simulated PSP capture outage for " + paymentId);
            }
            captureCounts.computeIfAbsent(paymentId, key -> new AtomicInteger()).incrementAndGet();
        }

        @Override
        public void refund(String paymentId, long amountMinor, String currency) {
            refundCounts.computeIfAbsent(paymentId, key -> new AtomicInteger()).incrementAndGet();
        }

        void failNextPreAuthFor(String paymentId) {
            failNextPreAuth.add(paymentId);
        }

        void failNextCaptureFor(String paymentId) {
            failNextCapture.add(paymentId);
        }

        void clearFailureTriggers() {
            failNextPreAuth.clear();
            failNextCapture.clear();
        }

        int preAuthCount(String paymentId) {
            return preAuthCounts.getOrDefault(paymentId, new AtomicInteger()).get();
        }

        int captureCount(String paymentId) {
            return captureCounts.getOrDefault(paymentId, new AtomicInteger()).get();
        }

        int refundCount(String paymentId) {
            return refundCounts.getOrDefault(paymentId, new AtomicInteger()).get();
        }
    }
}
