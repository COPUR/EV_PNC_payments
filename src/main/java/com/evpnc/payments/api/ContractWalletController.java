package com.evpnc.payments.api;

import com.evpnc.payments.wallet.CommandMetadata;
import com.evpnc.payments.wallet.CommandOutcome;
import com.evpnc.payments.wallet.ContractWalletSagaService;
import com.evpnc.payments.wallet.ContractWalletView;
import com.evpnc.payments.wallet.PaymentHoldRecord;
import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Thin REST boundary implementing openapi/contract-wallet-v1.yaml over ContractWalletSagaService.
 */
@RestController
@RequestMapping("/v1")
public class ContractWalletController {

    private static final Pattern TENANT_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
    private static final Pattern REF_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");
    private static final Pattern IDEM_PATTERN = Pattern.compile("^[a-zA-Z0-9._:-]{8,128}$");
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9._:-]{1,128}$");
    private static final Pattern TRACEPARENT_PATTERN = Pattern.compile(
        "^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$"
    );
    private static final String ZERO_TRACE_ID = "00000000000000000000000000000000";
    private static final String ZERO_PARENT_ID = "0000000000000000";

    private final ContractWalletSagaService walletService;

    public ContractWalletController(ContractWalletSagaService walletService) {
        this.walletService = Objects.requireNonNull(walletService, "walletService must not be null");
    }

    @PostMapping(
        path = "/contract-wallets",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('PAYMENTS_ADMIN', 'WALLET_WRITER', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:wallet:write')")
    public ResponseEntity<ContractWalletView> registerWallet(
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.CreateWalletRequest body
    ) {
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<ContractWalletView> outcome = walletService.registerWallet(meta, body.toCommand());
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status)
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(outcome.result());
    }

    @GetMapping(path = "/contract-wallets/{walletId}", produces = MediaType.APPLICATION_JSON_VALUE)
    @PreAuthorize("hasAnyRole('PAYMENTS_READER', 'PAYMENTS_ADMIN', 'WALLET_WRITER', 'CPO_OPERATOR', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:wallet:read')")
    public ResponseEntity<ContractWalletView> getWallet(
        @PathVariable("walletId") String walletId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = requirePattern(tenantId, TENANT_PATTERN, "X-Tenant-Id");
        String validWalletId = requirePattern(walletId, REF_PATTERN, "walletId");
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        return ResponseEntity.ok()
            .headers(headers)
            .body(walletService.getWallet(validTenant, validWalletId));
    }

    @PostMapping(
        path = "/contract-wallets/{walletId}/revoke",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('PAYMENTS_ADMIN', 'WALLET_WRITER', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:wallet:write')")
    public ResponseEntity<ContractWalletView> revokeWallet(
        @PathVariable("walletId") String walletId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.RevokeWalletRequest body
    ) {
        String validWalletId = requirePattern(walletId, REF_PATTERN, "walletId");
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<ContractWalletView> outcome = walletService.revokeWallet(meta, validWalletId, body.toCommand());
        return ResponseEntity.ok()
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(outcome.result());
    }

    @PostMapping(
        path = "/contract-wallets/{walletId}/pre-auth",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('CPO_OPERATOR', 'PAYMENTS_ADMIN', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:saga:write')")
    public ResponseEntity<PaymentsDtos.PaymentTransactionResponse> preAuthorize(
        @PathVariable("walletId") String walletId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.PreAuthRequest body
    ) {
        String validWalletId = requirePattern(walletId, REF_PATTERN, "walletId");
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<PaymentHoldRecord> outcome = walletService.preAuthorize(meta, validWalletId, body.toCommand());
        HttpStatus status = outcome.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status)
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(PaymentsDtos.PaymentTransactionResponse.from(outcome.result()));
    }

    @GetMapping(path = "/payments/{paymentId}", produces = MediaType.APPLICATION_JSON_VALUE)
    @PreAuthorize("hasAnyRole('PAYMENTS_READER', 'PAYMENTS_ADMIN', 'CPO_OPERATOR', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:saga:read')")
    public ResponseEntity<PaymentsDtos.PaymentTransactionResponse> getPayment(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = requirePattern(tenantId, TENANT_PATTERN, "X-Tenant-Id");
        String validPaymentId = requirePattern(paymentId, REF_PATTERN, "paymentId");
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        return ResponseEntity.ok()
            .headers(headers)
            .body(PaymentsDtos.PaymentTransactionResponse.from(walletService.getPayment(validTenant, validPaymentId)));
    }

    @PostMapping(
        path = "/payments/{paymentId}/capture",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('CPO_OPERATOR', 'PAYMENTS_ADMIN', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:saga:write')")
    public ResponseEntity<PaymentsDtos.PaymentTransactionResponse> captureFromCdr(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.CaptureCdrRequest body
    ) {
        String validPaymentId = requirePattern(paymentId, REF_PATTERN, "paymentId");
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<PaymentHoldRecord> outcome =
            walletService.captureFromCdr(meta, validPaymentId, body.toCommand());
        return ResponseEntity.ok()
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(PaymentsDtos.PaymentTransactionResponse.from(outcome.result()));
    }

    @PostMapping(
        path = "/payments/{paymentId}/release",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('CPO_OPERATOR', 'PAYMENTS_ADMIN', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:saga:write')")
    public ResponseEntity<PaymentsDtos.PaymentTransactionResponse> releasePreAuthorization(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.ReleaseRequest body
    ) {
        String validPaymentId = requirePattern(paymentId, REF_PATTERN, "paymentId");
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<PaymentHoldRecord> outcome =
            walletService.releasePreAuthorization(meta, validPaymentId, body.toCommand());
        return ResponseEntity.ok()
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(PaymentsDtos.PaymentTransactionResponse.from(outcome.result()));
    }

    @PostMapping(
        path = "/payments/{paymentId}/refund",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    @PreAuthorize("hasAnyRole('PAYMENTS_ADMIN', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:refund:write')")
    public ResponseEntity<PaymentsDtos.PaymentTransactionResponse> refundPayment(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader("Idempotency-Key") String idempotencyKey,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody PaymentsDtos.RefundRequest body
    ) {
        String validPaymentId = requirePattern(paymentId, REF_PATTERN, "paymentId");
        CommandMetadata meta = buildMetadata(tenantId, idempotencyKey, requestId, traceparent);
        CommandOutcome<PaymentHoldRecord> outcome =
            walletService.refundCapturedPayment(meta, validPaymentId, body.toCommand());
        return ResponseEntity.ok()
            .headers(correlationHeaders(meta.requestId(), meta.traceparent()))
            .body(PaymentsDtos.PaymentTransactionResponse.from(outcome.result()));
    }

    @GetMapping(path = "/payments/outbox", produces = MediaType.APPLICATION_JSON_VALUE)
    @PreAuthorize("hasAnyRole('PAYMENTS_READER', 'PAYMENTS_ADMIN', 'AUDITOR', 'ADMIN')"
        + " or hasAuthority('SCOPE_payments:outbox:read')")
    public ResponseEntity<PaymentsDtos.OutboxSnapshotResponse> listOutboxEvents(
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = requirePattern(tenantId, TENANT_PATTERN, "X-Tenant-Id");
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        return ResponseEntity.ok()
            .headers(headers)
            .body(new PaymentsDtos.OutboxSnapshotResponse(validTenant, walletService.outboxSnapshot(validTenant)));
    }

    private static CommandMetadata buildMetadata(
        String tenantId,
        String idempotencyKey,
        String requestId,
        String traceparent
    ) {
        String validTenant = requirePattern(tenantId, TENANT_PATTERN, "X-Tenant-Id");
        String validIdem = requirePattern(idempotencyKey, IDEM_PATTERN, "Idempotency-Key");
        String resolvedReqId = resolveRequestId(requestId);
        String validTraceparent = resolveOptionalTraceparent(traceparent);
        return new CommandMetadata(validTenant, validIdem, resolvedReqId, validTraceparent);
    }

    private static HttpHeaders buildCorrelationHeaders(String requestId, String traceparent) {
        return correlationHeaders(resolveRequestId(requestId), resolveOptionalTraceparent(traceparent));
    }

    private static HttpHeaders correlationHeaders(String requestId, String traceparent) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Request-ID", requestId);
        if (traceparent != null && !traceparent.isBlank()) {
            headers.set("traceparent", traceparent);
        }
        return headers;
    }

    private static String resolveRequestId(String requestId) {
        if (requestId == null || requestId.isBlank()) {
            return UUID.randomUUID().toString();
        }
        return requirePattern(requestId, REQUEST_ID_PATTERN, "X-Request-ID");
    }

    private static String resolveOptionalTraceparent(String traceparent) {
        if (traceparent == null || traceparent.isBlank()) {
            return null;
        }
        String valid = requirePattern(traceparent, TRACEPARENT_PATTERN, "traceparent");
        String[] parts = valid.split("-");
        if (ZERO_TRACE_ID.equals(parts[1]) || ZERO_PARENT_ID.equals(parts[2])) {
            throw new IllegalArgumentException("traceparent must not have all-zero trace-id or parent-id");
        }
        return valid;
    }

    private static String requirePattern(String value, Pattern pattern, String name) {
        if (value == null || !pattern.matcher(value).matches()) {
            throw new IllegalArgumentException(name + " has invalid format");
        }
        return value;
    }
}
