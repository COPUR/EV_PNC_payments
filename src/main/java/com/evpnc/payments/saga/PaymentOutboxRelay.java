package com.evpnc.payments.saga;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Relays pending PostgreSQL outbox events to Kafka with CloudEvents headers using
 * {@code FOR UPDATE SKIP LOCKED} for multi-instance safety and scheduled post-outage recovery.
 */
@Service
public class PaymentOutboxRelay {

    public static final String HEADER_CE_SPECVERSION = "ce_specversion";
    public static final String HEADER_CE_ID = "ce_id";
    public static final String HEADER_CE_TYPE = "ce_type";
    public static final String HEADER_CE_SOURCE = "ce_source";
    public static final String CE_SPECVERSION = "1.0";
    public static final String CE_SOURCE = "urn:evpnc:service:payments";

    private static final Logger LOG = LoggerFactory.getLogger(PaymentOutboxRelay.class);

    private enum RelayStep {
        PUBLISHED,
        EMPTY,
        FAILED
    }

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final long publishTimeoutMillis;
    private final int batchSize;
    private final ReentrantLock relayLock = new ReentrantLock();

    public PaymentOutboxRelay(
        JdbcTemplate jdbcTemplate,
        KafkaTemplate<String, String> kafkaTemplate,
        PlatformTransactionManager transactionManager,
        @Value("${payments.saga.outbox-publish-timeout-ms:5000}") long publishTimeoutMillis,
        @Value("${payments.saga.outbox-batch-size:100}") int batchSize
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.publishTimeoutMillis = Math.max(1L, publishTimeoutMillis);
        this.batchSize = Math.max(1, batchSize);
    }

    @Scheduled(fixedDelayString = "${payments.saga.outbox-poll-delay-ms:1000}")
    public void scheduledRelayPending() {
        relayPending();
    }

    public int relayPending() {
        relayLock.lock();
        try {
            int published = 0;
            for (int i = 0; i < batchSize; i++) {
                RelayStep step = relayNextPending();
                if (step == RelayStep.PUBLISHED) {
                    published++;
                } else {
                    break;
                }
            }
            return published;
        } finally {
            relayLock.unlock();
        }
    }

    private RelayStep relayNextPending() {
        RelayStep result = transactionTemplate.execute(status -> {
            List<OutboxEventRecord> rows = jdbcTemplate.query(
                """
                SELECT event_id, topic, partition_key, event_type, payment_state,
                       minor_amount, currency, payload, status, attempts, created_at, published_at
                FROM payment_outbox
                WHERE status = ?
                ORDER BY seq ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 1
                """,
                this::mapOutboxEvent,
                PersistentPaymentSagaService.OUTBOX_STATUS_PENDING
            );
            if (rows.isEmpty()) {
                return RelayStep.EMPTY;
            }

            OutboxEventRecord event = rows.getFirst();
            ProducerRecord<String, String> record = new ProducerRecord<>(
                event.topic(),
                event.partitionKey(),
                event.payload()
            );
            record.headers()
                .add(new RecordHeader(HEADER_CE_SPECVERSION, CE_SPECVERSION.getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader(HEADER_CE_ID, event.eventId().getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader(HEADER_CE_TYPE, event.eventType().getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader(HEADER_CE_SOURCE, CE_SOURCE.getBytes(StandardCharsets.UTF_8)));

            try {
                kafkaTemplate.send(record).get(publishTimeoutMillis, TimeUnit.MILLISECONDS);
                jdbcTemplate.update(
                    """
                    UPDATE payment_outbox
                    SET status = ?, attempts = attempts + 1, published_at = ?
                    WHERE event_id = ? AND status = ?
                    """,
                    PersistentPaymentSagaService.OUTBOX_STATUS_PUBLISHED,
                    Timestamp.from(Instant.now()),
                    event.eventId(),
                    PersistentPaymentSagaService.OUTBOX_STATUS_PENDING
                );
                return RelayStep.PUBLISHED;
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                incrementAttempts(event.eventId());
                LOG.warn("Interrupted while relaying outbox event {}", event.eventId(), ex);
                return RelayStep.FAILED;
            } catch (Exception ex) {
                incrementAttempts(event.eventId());
                LOG.warn(
                    "Kafka broker unavailable while relaying outbox event {}; retaining PENDING row",
                    event.eventId(),
                    ex
                );
                return RelayStep.FAILED;
            }
        });
        return result != null ? result : RelayStep.EMPTY;
    }

    private void incrementAttempts(String eventId) {
        jdbcTemplate.update(
            """
            UPDATE payment_outbox
            SET attempts = attempts + 1
            WHERE event_id = ? AND status = ?
            """,
            eventId,
            PersistentPaymentSagaService.OUTBOX_STATUS_PENDING
        );
    }

    private OutboxEventRecord mapOutboxEvent(ResultSet rs, int rowNum) throws SQLException {
        Timestamp publishedAt = rs.getTimestamp("published_at");
        return new OutboxEventRecord(
            rs.getString("event_id"),
            rs.getString("topic"),
            rs.getString("partition_key"),
            rs.getString("event_type"),
            PaymentState.valueOf(rs.getString("payment_state")),
            rs.getLong("minor_amount"),
            rs.getString("currency"),
            rs.getString("payload"),
            rs.getString("status"),
            rs.getInt("attempts"),
            rs.getTimestamp("created_at").toInstant(),
            publishedAt != null ? publishedAt.toInstant() : null
        );
    }
}
