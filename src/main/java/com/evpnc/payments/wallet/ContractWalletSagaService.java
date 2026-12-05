package com.evpnc.payments.wallet;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * Consented EV Plug&Charge contract wallet, spend cap enforcer, and PSP saga orchestrator (EV-19 / EV-08).
 */
@Service
public class ContractWalletSagaService {

    private static final String TOPIC_WALLET_EVENTS = "ev.payment.wallet-state-changed.v1";
    private static final String TOPIC_PAYMENT_EVENTS = "ev.payment.payment-state-changed.v1";
    private static final String SOURCE_PAYMENTS = "urn:evpnc:service:payments";
    private static final long IDEMPOTENCY_TTL_SECONDS = 86_400L;

    public record RegisterWalletCommand(
        String walletId,
        String contractId,
        String emaid,
        String vehicleRef,
        String driverRef,
        String consentGrantId,
        String mandateId,
        long perTxCapMinor,
        long dailyCapMinor,
        String currency,
        Instant expiresAt
    ) {
    }

    public record RevokeWalletCommand(String reason) {
    }

    public record PreAuthCommand(
        String paymentId,
        String mandateId,
        String sessionId,
        long preAuthMinor,
        String currency
    ) {
    }

    public record CaptureCdrCommand(String cdrId, long finalCdrMinor) {
    }

    public record ReleaseCommand(String reason) {
    }

    public record RefundCommand(String reason) {
    }

    private record IdempotencyEntry(Object fingerprint, Object response, Instant expiresAt) {
    }

    private final PspGatewayPort pspGateway;
    private final Clock clock;
    private final Map<String, ContractWallet> wallets = new ConcurrentHashMap<>();
    private final Map<String, PaymentHoldRecord> payments = new ConcurrentHashMap<>();
    private final Map<String, IdempotencyEntry> idempotencyStore = new ConcurrentHashMap<>();
    private final List<OutboxEventRecord> outbox = new CopyOnWriteArrayList<>();

    @Autowired
    public ContractWalletSagaService(PspGatewayPort pspGateway, Clock clock) {
        this.pspGateway = Objects.requireNonNull(pspGateway, "pspGateway must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public synchronized CommandOutcome<ContractWalletView> registerWallet(
        CommandMetadata meta,
        RegisterWalletCommand cmd
    ) {
        requireMetadata(meta);
        requireWalletInput(cmd);
        Instant now = clock.instant();
        if (cmd.expiresAt() != null && !cmd.expiresAt().isAfter(now)) {
            throw new IllegalArgumentException("expiresAt must be in the future");
        }

        String idemKey = idemScope(meta.tenantId(), "REGISTER", meta.idempotencyKey());
        ContractWalletView replayed = checkReplay(idemKey, cmd, ContractWalletView.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        String walletKey = tenantKey(meta.tenantId(), cmd.walletId());
        if (wallets.containsKey(walletKey)) {
            throw new WalletConflictException("Wallet already exists: " + cmd.walletId());
        }

        ContractWallet wallet = new ContractWallet(
            cmd.walletId(),
            meta.tenantId(),
            cmd.contractId(),
            cmd.emaid(),
            cmd.vehicleRef(),
            cmd.driverRef(),
            cmd.consentGrantId(),
            cmd.mandateId(),
            cmd.perTxCapMinor(),
            cmd.dailyCapMinor(),
            cmd.currency(),
            WalletStatus.ACTIVE,
            cmd.expiresAt(),
            null,
            now
        );
        wallets.put(walletKey, wallet);
        emitWalletEvent(
            meta,
            wallet,
            "ContractWalletActivated",
            "ev.payment.contract-wallet-activated.v1",
            now
        );
        ContractWalletView view = ContractWalletView.from(wallet, 0L);
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, view, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(view, false);
    }

    public ContractWalletView getWallet(String tenantId, String walletId) {
        requireNonBlank(tenantId, "tenantId");
        requireNonBlank(walletId, "walletId");
        ContractWallet wallet = requireWallet(tenantId, walletId);
        long spentToday = computeDailySpentMinor(
            tenantId,
            walletId,
            LocalDate.ofInstant(clock.instant(), ZoneOffset.UTC)
        );
        return ContractWalletView.from(wallet, spentToday);
    }

    public synchronized CommandOutcome<ContractWalletView> revokeWallet(
        CommandMetadata meta,
        String walletId,
        RevokeWalletCommand cmd
    ) {
        requireMetadata(meta);
        requireNonBlank(walletId, "walletId");
        requireNonBlank(cmd.reason(), "reason");
        Instant now = clock.instant();

        String idemKey = idemScope(meta.tenantId(), "REVOKE:" + walletId, meta.idempotencyKey());
        ContractWalletView replayed = checkReplay(idemKey, cmd, ContractWalletView.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        ContractWallet current = requireWallet(meta.tenantId(), walletId);
        ContractWallet updated = current.status() == WalletStatus.REVOKED
            ? current
            : new ContractWallet(
                current.walletId(),
                current.tenantId(),
                current.contractId(),
                current.emaid(),
                current.vehicleRef(),
                current.driverRef(),
                current.consentGrantId(),
                current.mandateId(),
                current.perTxCapMinor(),
                current.dailyCapMinor(),
                current.currency(),
                WalletStatus.REVOKED,
                current.expiresAt(),
                now,
                now
            );
        if (current.status() != WalletStatus.REVOKED) {
            wallets.put(tenantKey(meta.tenantId(), walletId), updated);
            emitWalletEvent(
                meta,
                updated,
                "ContractWalletRevoked",
                "ev.payment.contract-wallet-revoked.v1",
                now
            );
        }
        long spentToday = computeDailySpentMinor(
            meta.tenantId(),
            walletId,
            LocalDate.ofInstant(now, ZoneOffset.UTC)
        );
        ContractWalletView view = ContractWalletView.from(updated, spentToday);
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, view, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(view, false);
    }

    public synchronized CommandOutcome<PaymentHoldRecord> preAuthorize(
        CommandMetadata meta,
        String walletId,
        PreAuthCommand cmd
    ) {
        requireMetadata(meta);
        requireNonBlank(walletId, "walletId");
        requireNonBlank(cmd.paymentId(), "paymentId");
        requireNonBlank(cmd.mandateId(), "mandateId");
        requireNonBlank(cmd.currency(), "currency");
        if (cmd.preAuthMinor() <= 0L) {
            throw new IllegalArgumentException("preAuthMinor must be positive");
        }
        Instant now = clock.instant();
        LocalDate today = LocalDate.ofInstant(now, ZoneOffset.UTC);

        String idemKey = idemScope(meta.tenantId(), "PRE_AUTH:" + walletId, meta.idempotencyKey());
        PaymentHoldRecord replayed = checkReplay(idemKey, cmd, PaymentHoldRecord.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        ContractWallet wallet = requireWallet(meta.tenantId(), walletId);
        ensureActiveConsent(wallet, cmd.mandateId(), cmd.currency(), now);
        enforceSpendCaps(wallet, cmd.preAuthMinor(), today);

        String paymentKey = tenantKey(meta.tenantId(), cmd.paymentId());
        if (payments.containsKey(paymentKey)) {
            throw new WalletConflictException("Payment already exists: " + cmd.paymentId());
        }

        String pspRef = pspGateway.preAuthorize(
            cmd.paymentId(),
            wallet.driverRef(),
            cmd.preAuthMinor(),
            cmd.currency()
        );
        PaymentHoldRecord hold = new PaymentHoldRecord(
            cmd.paymentId(),
            meta.tenantId(),
            walletId,
            wallet.mandateId(),
            cmd.sessionId(),
            null,
            wallet.driverRef(),
            cmd.preAuthMinor(),
            0L,
            cmd.currency(),
            SagaPaymentState.AUTHORIZED,
            pspRef,
            false,
            null,
            today,
            now
        );
        payments.put(paymentKey, hold);
        emitPaymentEvent(
            meta,
            hold,
            "PaymentPreAuthorized",
            "ev.payment.payment-pre-authorized.v1",
            cmd.preAuthMinor(),
            now
        );
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, hold, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(hold, false);
    }

    public PaymentHoldRecord getPayment(String tenantId, String paymentId) {
        requireNonBlank(tenantId, "tenantId");
        requireNonBlank(paymentId, "paymentId");
        return requirePayment(tenantId, paymentId);
    }

    public synchronized CommandOutcome<PaymentHoldRecord> captureFromCdr(
        CommandMetadata meta,
        String paymentId,
        CaptureCdrCommand cmd
    ) {
        requireMetadata(meta);
        requireNonBlank(paymentId, "paymentId");
        requireNonBlank(cmd.cdrId(), "cdrId");
        if (cmd.finalCdrMinor() < 0L) {
            throw new IllegalArgumentException("finalCdrMinor must not be negative");
        }
        Instant now = clock.instant();

        String idemKey = idemScope(meta.tenantId(), "CAPTURE:" + paymentId, meta.idempotencyKey());
        PaymentHoldRecord replayed = checkReplay(idemKey, cmd, PaymentHoldRecord.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        PaymentHoldRecord cur = requirePayment(meta.tenantId(), paymentId);
        if (cur.state() != SagaPaymentState.AUTHORIZED) {
            throw new WalletConflictException("Cannot capture payment in state " + cur.state());
        }
        if (cmd.finalCdrMinor() > cur.preAuthMinor()) {
            throw new SpendCapExceededException("Capture amount exceeds pre-authorization hold");
        }

        try {
            pspGateway.capture(paymentId, cur.pspReference(), cmd.finalCdrMinor(), cur.currency());
        } catch (PspGatewayException ex) {
            pspGateway.release(paymentId, cur.pspReference(), "capture_failed:" + ex.getMessage());
            PaymentHoldRecord compensated = new PaymentHoldRecord(
                cur.paymentId(),
                cur.tenantId(),
                cur.walletId(),
                cur.mandateId(),
                cur.sessionId(),
                cmd.cdrId(),
                cur.driverRef(),
                cur.preAuthMinor(),
                0L,
                cur.currency(),
                SagaPaymentState.COMPENSATED_RELEASED,
                cur.pspReference(),
                true,
                ex.getMessage(),
                cur.occurredDayUtc(),
                now
            );
            payments.put(tenantKey(meta.tenantId(), paymentId), compensated);
            emitPaymentEvent(
                meta,
                compensated,
                "PaymentCaptureCompensated",
                "ev.payment.payment-capture-compensated.v1",
                0L,
                now
            );
            throw new CaptureCompensatedException(
                "PSP capture failed (" + ex.getMessage() + "); pre-auth released and dunning queued"
            );
        }

        PaymentHoldRecord captured = new PaymentHoldRecord(
            cur.paymentId(),
            cur.tenantId(),
            cur.walletId(),
            cur.mandateId(),
            cur.sessionId(),
            cmd.cdrId(),
            cur.driverRef(),
            cur.preAuthMinor(),
            cmd.finalCdrMinor(),
            cur.currency(),
            SagaPaymentState.CAPTURED,
            cur.pspReference(),
            false,
            null,
            cur.occurredDayUtc(),
            now
        );
        payments.put(tenantKey(meta.tenantId(), paymentId), captured);
        emitPaymentEvent(
            meta,
            captured,
            "PaymentCaptured",
            "ev.payment.payment-captured.v1",
            cmd.finalCdrMinor(),
            now
        );
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, captured, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(captured, false);
    }

    public synchronized CommandOutcome<PaymentHoldRecord> releasePreAuthorization(
        CommandMetadata meta,
        String paymentId,
        ReleaseCommand cmd
    ) {
        requireMetadata(meta);
        requireNonBlank(paymentId, "paymentId");
        requireNonBlank(cmd.reason(), "reason");
        Instant now = clock.instant();

        String idemKey = idemScope(meta.tenantId(), "RELEASE:" + paymentId, meta.idempotencyKey());
        PaymentHoldRecord replayed = checkReplay(idemKey, cmd, PaymentHoldRecord.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        PaymentHoldRecord cur = requirePayment(meta.tenantId(), paymentId);
        if (cur.state() != SagaPaymentState.AUTHORIZED) {
            throw new WalletConflictException("Cannot release payment in state " + cur.state());
        }

        pspGateway.release(paymentId, cur.pspReference(), cmd.reason());
        PaymentHoldRecord released = new PaymentHoldRecord(
            cur.paymentId(),
            cur.tenantId(),
            cur.walletId(),
            cur.mandateId(),
            cur.sessionId(),
            cur.cdrId(),
            cur.driverRef(),
            cur.preAuthMinor(),
            0L,
            cur.currency(),
            SagaPaymentState.RELEASED,
            cur.pspReference(),
            false,
            cmd.reason(),
            cur.occurredDayUtc(),
            now
        );
        payments.put(tenantKey(meta.tenantId(), paymentId), released);
        emitPaymentEvent(
            meta,
            released,
            "PaymentPreAuthReleased",
            "ev.payment.payment-pre-auth-released.v1",
            0L,
            now
        );
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, released, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(released, false);
    }

    public synchronized CommandOutcome<PaymentHoldRecord> refundCapturedPayment(
        CommandMetadata meta,
        String paymentId,
        RefundCommand cmd
    ) {
        requireMetadata(meta);
        requireNonBlank(paymentId, "paymentId");
        requireNonBlank(cmd.reason(), "reason");
        Instant now = clock.instant();

        String idemKey = idemScope(meta.tenantId(), "REFUND:" + paymentId, meta.idempotencyKey());
        PaymentHoldRecord replayed = checkReplay(idemKey, cmd, PaymentHoldRecord.class, now);
        if (replayed != null) {
            return new CommandOutcome<>(replayed, true);
        }

        PaymentHoldRecord cur = requirePayment(meta.tenantId(), paymentId);
        if (cur.state() != SagaPaymentState.CAPTURED) {
            throw new WalletConflictException("Only CAPTURED payments can be refunded");
        }

        pspGateway.refund(paymentId, cur.pspReference(), cur.settledMinor(), cur.currency(), cmd.reason());
        PaymentHoldRecord refunded = new PaymentHoldRecord(
            cur.paymentId(),
            cur.tenantId(),
            cur.walletId(),
            cur.mandateId(),
            cur.sessionId(),
            cur.cdrId(),
            cur.driverRef(),
            cur.preAuthMinor(),
            cur.settledMinor(),
            cur.currency(),
            SagaPaymentState.REFUNDED,
            cur.pspReference(),
            false,
            cmd.reason(),
            cur.occurredDayUtc(),
            now
        );
        payments.put(tenantKey(meta.tenantId(), paymentId), refunded);
        emitPaymentEvent(
            meta,
            refunded,
            "PaymentRefunded",
            "ev.payment.payment-refunded.v1",
            cur.settledMinor(),
            now
        );
        idempotencyStore.put(idemKey, new IdempotencyEntry(cmd, refunded, now.plusSeconds(IDEMPOTENCY_TTL_SECONDS)));
        return new CommandOutcome<>(refunded, false);
    }

    public List<OutboxEventRecord> outboxSnapshot(String tenantId) {
        requireNonBlank(tenantId, "tenantId");
        return outbox.stream()
            .filter(event -> tenantId.equals(event.headers().tenantId()))
            .toList();
    }

    private <T> T checkReplay(String scopeKey, Object fingerprint, Class<T> type, Instant now) {
        IdempotencyEntry existing = idempotencyStore.get(scopeKey);
        if (existing == null || !existing.expiresAt().isAfter(now)) {
            return null;
        }
        if (!Objects.equals(existing.fingerprint(), fingerprint)) {
            throw new WalletConflictException("Idempotency-Key already used with a different request payload");
        }
        return type.cast(existing.response());
    }

    private ContractWallet requireWallet(String tenantId, String walletId) {
        ContractWallet wallet = wallets.get(tenantKey(tenantId, walletId));
        if (wallet == null) {
            throw new WalletNotFoundException("Contract wallet not found: " + walletId);
        }
        return wallet;
    }

    private PaymentHoldRecord requirePayment(String tenantId, String paymentId) {
        PaymentHoldRecord hold = payments.get(tenantKey(tenantId, paymentId));
        if (hold == null) {
            throw new WalletNotFoundException("Payment transaction not found: " + paymentId);
        }
        return hold;
    }

    private void ensureActiveConsent(ContractWallet wallet, String mandateId, String currency, Instant now) {
        if (wallet.status() == WalletStatus.REVOKED) {
            throw new ConsentRevokedException("Contract wallet consent has been revoked");
        }
        if (wallet.expiresAt() != null && !wallet.expiresAt().isAfter(now)) {
            throw new ConsentRevokedException("Contract wallet mandate has expired");
        }
        if (!wallet.mandateId().equals(mandateId)) {
            throw new ConsentRevokedException("Mandate identifier does not match active contract wallet");
        }
        if (!wallet.currency().equals(currency)) {
            throw new IllegalArgumentException("Currency mismatch with contract wallet");
        }
    }

    private void enforceSpendCaps(ContractWallet wallet, long preAuthMinor, LocalDate dayUtc) {
        if (preAuthMinor > wallet.perTxCapMinor()) {
            throw new SpendCapExceededException("Requested preAuthMinor exceeds perTxCapMinor");
        }
        long usedToday = computeDailySpentMinor(wallet.tenantId(), wallet.walletId(), dayUtc);
        if (usedToday > wallet.dailyCapMinor() - preAuthMinor) {
            throw new SpendCapExceededException("Requested preAuthMinor exceeds dailyCapMinor");
        }
    }

    private long computeDailySpentMinor(String tenantId, String walletId, LocalDate dayUtc) {
        long total = 0L;
        for (PaymentHoldRecord rec : payments.values()) {
            if (!tenantId.equals(rec.tenantId())
                || !walletId.equals(rec.walletId())
                || !dayUtc.equals(rec.occurredDayUtc())) {
                continue;
            }
            if (rec.state() == SagaPaymentState.AUTHORIZED) {
                total += rec.preAuthMinor();
            } else if (rec.state() == SagaPaymentState.CAPTURED) {
                total += rec.settledMinor();
            }
        }
        return total;
    }

    private void emitWalletEvent(
        CommandMetadata meta,
        ContractWallet wallet,
        String eventType,
        String ceType,
        Instant now
    ) {
        CloudEventHeaders headers = buildHeaders(meta, wallet.walletId(), wallet.mandateId(), ceType, now);
        outbox.add(new OutboxEventRecord(
            TOPIC_WALLET_EVENTS,
            wallet.walletId(),
            eventType,
            wallet.dailyCapMinor(),
            wallet.currency(),
            false,
            null,
            headers
        ));
    }

    private void emitPaymentEvent(
        CommandMetadata meta,
        PaymentHoldRecord hold,
        String eventType,
        String ceType,
        long minorAmount,
        Instant now
    ) {
        CloudEventHeaders headers = buildHeaders(meta, hold.paymentId(), hold.mandateId(), ceType, now);
        outbox.add(new OutboxEventRecord(
            TOPIC_PAYMENT_EVENTS,
            hold.paymentId(),
            eventType,
            minorAmount,
            hold.currency(),
            hold.dunningRequired(),
            hold.compensationReason(),
            headers
        ));
    }

    private static CloudEventHeaders buildHeaders(
        CommandMetadata meta,
        String subject,
        String mandateId,
        String ceType,
        Instant now
    ) {
        String traceparent = (meta.traceparent() != null && !meta.traceparent().isBlank())
            ? meta.traceparent()
            : generateTraceparent();
        String correlationId = (meta.requestId() != null && !meta.requestId().isBlank())
            ? meta.requestId()
            : UUID.randomUUID().toString();
        return new CloudEventHeaders(
            UUID.randomUUID().toString(),
            "1.0",
            ceType,
            SOURCE_PAYMENTS,
            now,
            subject,
            traceparent,
            correlationId,
            mandateId,
            "pseudonymous",
            meta.tenantId()
        );
    }

    private static String generateTraceparent() {
        String traceId = UUID.randomUUID().toString().replace("-", "");
        String spanId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        return "00-" + traceId + "-" + spanId + "-01";
    }

    private static void requireMetadata(CommandMetadata meta) {
        if (meta == null) {
            throw new IllegalArgumentException("CommandMetadata must not be null");
        }
        requireNonBlank(meta.tenantId(), "tenantId");
        requireNonBlank(meta.idempotencyKey(), "idempotencyKey");
    }

    private static void requireWalletInput(RegisterWalletCommand cmd) {
        if (cmd == null) {
            throw new IllegalArgumentException("RegisterWalletCommand must not be null");
        }
        requireNonBlank(cmd.walletId(), "walletId");
        requireNonBlank(cmd.contractId(), "contractId");
        requireNonBlank(cmd.emaid(), "emaid");
        requireNonBlank(cmd.vehicleRef(), "vehicleRef");
        requireNonBlank(cmd.driverRef(), "driverRef");
        requireNonBlank(cmd.consentGrantId(), "consentGrantId");
        requireNonBlank(cmd.mandateId(), "mandateId");
        requireNonBlank(cmd.currency(), "currency");
        if (cmd.perTxCapMinor() <= 0L) {
            throw new IllegalArgumentException("perTxCapMinor must be positive");
        }
        if (cmd.dailyCapMinor() < cmd.perTxCapMinor()) {
            throw new IllegalArgumentException("dailyCapMinor must be >= perTxCapMinor");
        }
    }

    private static void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }

    private static String tenantKey(String tenantId, String entityId) {
        return tenantId + "::" + entityId;
    }

    private static String idemScope(String tenantId, String op, String key) {
        return tenantId + "::" + op + "::" + key;
    }
}
