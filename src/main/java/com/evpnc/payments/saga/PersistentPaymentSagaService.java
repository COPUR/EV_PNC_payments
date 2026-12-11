package com.evpnc.payments.saga;

import com.evpnc.payments.PaymentSagaService.PaymentState;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

/**
 * ACID PostgreSQL payment saga orchestrator with transactional outbox and (consumer, ce_id) idempotency.
 */
@Service
public class PersistentPaymentSagaService {

    public static final String CDR_CONSUMER_ID = "ev-pnc-payments-cdr";
    public static final String OUTBOX_STATUS_PENDING = "PENDING";
    public static final String OUTBOX_STATUS_PUBLISHED = "PUBLISHED";

    private final JdbcTemplate jdbcTemplate;
    private final PspGateway pspGateway;
    private final ObjectMapper objectMapper;

    public PersistentPaymentSagaService(
        JdbcTemplate jdbcTemplate,
        PspGateway pspGateway,
        ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.pspGateway = pspGateway;
        this.objectMapper = objectMapper;
    }

    /**
     * Atomically creates a payment saga row and AUTHORIZED outbox event using PostgreSQL ON CONFLICT idempotency.
     * The PSP pre-authorization call runs last inside the transaction so PSP failures roll back both tables cleanly;
     * commit-time retries rely on {@code paymentId} as the PSP idempotency key per ADR-0011.
     */
    @Transactional
    public PaymentSagaRecord authorize(String paymentId, String driverRef, long preAuthMinor, String currency) {
        if (isBlank(paymentId) || isBlank(driverRef) || isBlank(currency) || preAuthMinor <= 0L) {
            throw new IllegalArgumentException("Invalid payment authorization input");
        }
        Instant now = Instant.now();
        int inserted = jdbcTemplate.update(
            """
            INSERT INTO payment_saga (
                payment_id, driver_ref, pre_auth_minor, captured_minor,
                currency, state, psp_capture_cnt, updated_at
            ) VALUES (?, ?, ?, NULL, ?, ?, 0, ?)
            ON CONFLICT (payment_id) DO NOTHING
            """,
            paymentId,
            driverRef,
            preAuthMinor,
            currency,
            PaymentState.AUTHORIZED.name(),
            Timestamp.from(now)
        );
        if (inserted == 0) {
            return findByIdForUpdate(paymentId)
                .orElseThrow(() -> new IllegalStateException("Unknown paymentId: " + paymentId));
        }
        insertOutboxEvent(paymentId, driverRef, PaymentState.AUTHORIZED, preAuthMinor, currency, now);
        pspGateway.preAuthorize(paymentId, driverRef, preAuthMinor, currency);
        return new PaymentSagaRecord(
            paymentId,
            driverRef,
            preAuthMinor,
            null,
            currency,
            PaymentState.AUTHORIZED,
            0,
            now
        );
    }

    @Transactional
    public PaymentSagaRecord captureFromCdr(String ceId, String paymentId, long finalCdrMinor) {
        if (isBlank(ceId) || isBlank(paymentId)) {
            throw new IllegalArgumentException("Invalid CDR capture input");
        }
        Instant now = Instant.now();
        int recorded = jdbcTemplate.update(
            """
            INSERT INTO processed_messages (consumer, ce_id, payment_id, processed_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (consumer, ce_id) DO NOTHING
            """,
            CDR_CONSUMER_ID,
            ceId,
            paymentId,
            Timestamp.from(now)
        );
        if (recorded == 0) {
            return findById(paymentId)
                .orElseThrow(() -> new IllegalStateException("Unknown paymentId: " + paymentId));
        }

        PaymentSagaRecord current = findByIdForUpdate(paymentId)
            .orElseThrow(() -> new IllegalStateException("Unknown paymentId: " + paymentId));
        if (current.state() == PaymentState.CAPTURED) {
            return current;
        }
        if (current.state() != PaymentState.AUTHORIZED) {
            throw new IllegalStateException("Cannot capture payment in state: " + current.state());
        }
        if (finalCdrMinor < 0L || finalCdrMinor > current.preAuthMinor()) {
            throw new IllegalArgumentException("Capture amount out of pre-authorization bounds");
        }

        int newCaptureCount = current.pspCaptureCount() + 1;
        jdbcTemplate.update(
            """
            UPDATE payment_saga
            SET captured_minor = ?, state = ?, psp_capture_cnt = ?, updated_at = ?
            WHERE payment_id = ? AND state = ?
            """,
            finalCdrMinor,
            PaymentState.CAPTURED.name(),
            newCaptureCount,
            Timestamp.from(now),
            paymentId,
            PaymentState.AUTHORIZED.name()
        );
        insertOutboxEvent(
            paymentId,
            current.driverRef(),
            PaymentState.CAPTURED,
            finalCdrMinor,
            current.currency(),
            now
        );
        pspGateway.capture(paymentId, finalCdrMinor, current.currency());
        return new PaymentSagaRecord(
            current.paymentId(),
            current.driverRef(),
            current.preAuthMinor(),
            finalCdrMinor,
            current.currency(),
            PaymentState.CAPTURED,
            newCaptureCount,
            now
        );
    }

    @Transactional
    public PaymentSagaRecord refund(String paymentId) {
        if (isBlank(paymentId)) {
            throw new IllegalArgumentException("Invalid refund input");
        }
        PaymentSagaRecord current = findByIdForUpdate(paymentId)
            .orElseThrow(() -> new IllegalStateException("Unknown paymentId: " + paymentId));
        if (current.state() == PaymentState.REFUNDED) {
            return current;
        }
        if (current.state() != PaymentState.CAPTURED) {
            throw new IllegalStateException("Only CAPTURED payments can be refunded");
        }
        long refundMinor = Objects.requireNonNull(
            current.capturedMinor(),
            "CAPTURED payment missing capturedMinor"
        );
        Instant now = Instant.now();
        jdbcTemplate.update(
            """
            UPDATE payment_saga
            SET state = ?, updated_at = ?
            WHERE payment_id = ? AND state = ?
            """,
            PaymentState.REFUNDED.name(),
            Timestamp.from(now),
            paymentId,
            PaymentState.CAPTURED.name()
        );
        insertOutboxEvent(paymentId, current.driverRef(), PaymentState.REFUNDED, refundMinor, current.currency(), now);
        pspGateway.refund(paymentId, refundMinor, current.currency());
        return new PaymentSagaRecord(
            current.paymentId(),
            current.driverRef(),
            current.preAuthMinor(),
            current.capturedMinor(),
            current.currency(),
            PaymentState.REFUNDED,
            current.pspCaptureCount(),
            now
        );
    }

    public Optional<PaymentSagaRecord> findById(String paymentId) {
        List<PaymentSagaRecord> rows = jdbcTemplate.query(
            """
            SELECT payment_id, driver_ref, pre_auth_minor, captured_minor,
                   currency, state, psp_capture_cnt, updated_at
            FROM payment_saga
            WHERE payment_id = ?
            """,
            this::mapSagaRecord,
            paymentId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    public List<OutboxEventRecord> findOutboxEvents(String paymentId) {
        return jdbcTemplate.query(
            """
            SELECT event_id, topic, partition_key, event_type, payment_state,
                   minor_amount, currency, payload, status, attempts, created_at, published_at
            FROM payment_outbox
            WHERE partition_key = ?
            ORDER BY seq ASC
            """,
            this::mapOutboxEvent,
            paymentId
        );
    }

    public long countPendingOutboxEvents() {
        Long count = jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM payment_outbox WHERE status = ?",
            Long.class,
            OUTBOX_STATUS_PENDING
        );
        return count != null ? count : 0L;
    }

    public long countProcessedMessages(String paymentId) {
        Long count = jdbcTemplate.queryForObject(
            "SELECT COUNT(*) FROM processed_messages WHERE consumer = ? AND payment_id = ?",
            Long.class,
            CDR_CONSUMER_ID,
            paymentId
        );
        return count != null ? count : 0L;
    }

    private Optional<PaymentSagaRecord> findByIdForUpdate(String paymentId) {
        List<PaymentSagaRecord> rows = jdbcTemplate.query(
            """
            SELECT payment_id, driver_ref, pre_auth_minor, captured_minor,
                   currency, state, psp_capture_cnt, updated_at
            FROM payment_saga
            WHERE payment_id = ?
            FOR UPDATE
            """,
            this::mapSagaRecord,
            paymentId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    private void insertOutboxEvent(
        String paymentId,
        String driverRef,
        PaymentState state,
        long minorAmount,
        String currency,
        Instant occurredAt
    ) {
        String eventId = UUID.randomUUID().toString();
        String payload = objectMapper.writeValueAsString(
            new PaymentStateChangedPayload(paymentId, driverRef, state, minorAmount, currency, occurredAt)
        );
        jdbcTemplate.update(
            """
            INSERT INTO payment_outbox (
                event_id, topic, partition_key, event_type, payment_state,
                minor_amount, currency, payload, status, attempts, created_at, published_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, NULL)
            """,
            eventId,
            PaymentSagaMessagingConfig.TOPIC_PAYMENT_STATE_CHANGED,
            paymentId,
            PaymentSagaMessagingConfig.TOPIC_PAYMENT_STATE_CHANGED,
            state.name(),
            minorAmount,
            currency,
            payload,
            OUTBOX_STATUS_PENDING,
            Timestamp.from(occurredAt)
        );
    }

    private PaymentSagaRecord mapSagaRecord(ResultSet rs, int rowNum) throws SQLException {
        return new PaymentSagaRecord(
            rs.getString("payment_id"),
            rs.getString("driver_ref"),
            rs.getLong("pre_auth_minor"),
            rs.getObject("captured_minor", Long.class),
            rs.getString("currency"),
            PaymentState.valueOf(rs.getString("state")),
            rs.getInt("psp_capture_cnt"),
            rs.getTimestamp("updated_at").toInstant()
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

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
