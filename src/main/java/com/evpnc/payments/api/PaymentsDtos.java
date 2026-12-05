package com.evpnc.payments.api;

import com.evpnc.payments.wallet.ContractWalletSagaService.CaptureCdrCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.PreAuthCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RefundCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RegisterWalletCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.ReleaseCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RevokeWalletCommand;
import com.evpnc.payments.wallet.OutboxEventRecord;
import com.evpnc.payments.wallet.PaymentHoldRecord;
import com.evpnc.payments.wallet.SagaPaymentState;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;

public final class PaymentsDtos {

    private static final String REF_REGEX = "^[a-zA-Z0-9._-]{1,64}$";
    private static final String EMAID_REGEX = "^[A-Z]{2}-[A-Z0-9]{3}-[A-Z0-9-]{4,32}$";
    private static final String CURRENCY_REGEX = "^[A-Z]{3}$";

    private PaymentsDtos() {
    }

    public record CreateWalletRequest(
        @NotBlank @Pattern(regexp = REF_REGEX) String walletId,
        @NotBlank @Pattern(regexp = REF_REGEX) String contractId,
        @NotBlank @Pattern(regexp = EMAID_REGEX) String emaid,
        @NotBlank @Pattern(regexp = REF_REGEX) String vehicleRef,
        @NotBlank @Pattern(regexp = REF_REGEX) String driverRef,
        @NotBlank @Pattern(regexp = REF_REGEX) String consentGrantId,
        @NotBlank @Pattern(regexp = REF_REGEX) String mandateId,
        @NotNull @Positive Long perTxCapMinor,
        @NotNull @Positive Long dailyCapMinor,
        @NotBlank @Pattern(regexp = CURRENCY_REGEX) String currency,
        Instant expiresAt
    ) {
        public RegisterWalletCommand toCommand() {
            return new RegisterWalletCommand(
                walletId,
                contractId,
                emaid,
                vehicleRef,
                driverRef,
                consentGrantId,
                mandateId,
                perTxCapMinor,
                dailyCapMinor,
                currency,
                expiresAt
            );
        }
    }

    public record RevokeWalletRequest(
        @NotBlank @Size(min = 3, max = 120) String reason
    ) {
        public RevokeWalletCommand toCommand() {
            return new RevokeWalletCommand(reason);
        }
    }

    public record PreAuthRequest(
        @NotBlank @Pattern(regexp = REF_REGEX) String paymentId,
        @NotBlank @Pattern(regexp = REF_REGEX) String mandateId,
        @Pattern(regexp = REF_REGEX) String sessionId,
        @NotNull @Positive Long preAuthMinor,
        @NotBlank @Pattern(regexp = CURRENCY_REGEX) String currency
    ) {
        public PreAuthCommand toCommand() {
            return new PreAuthCommand(paymentId, mandateId, sessionId, preAuthMinor, currency);
        }
    }

    public record CaptureCdrRequest(
        @NotBlank @Pattern(regexp = REF_REGEX) String cdrId,
        @NotNull @Min(0L) Long finalCdrMinor
    ) {
        public CaptureCdrCommand toCommand() {
            return new CaptureCdrCommand(cdrId, finalCdrMinor);
        }
    }

    public record ReleaseRequest(
        @NotBlank @Size(min = 3, max = 120) String reason
    ) {
        public ReleaseCommand toCommand() {
            return new ReleaseCommand(reason);
        }
    }

    public record RefundRequest(
        @NotBlank @Size(min = 3, max = 120) String reason
    ) {
        public RefundCommand toCommand() {
            return new RefundCommand(reason);
        }
    }

    public record PaymentTransactionResponse(
        String paymentId,
        String tenantId,
        String walletId,
        String mandateId,
        String sessionId,
        String cdrId,
        String driverRef,
        long preAuthMinor,
        long settledMinor,
        String currency,
        SagaPaymentState state,
        String pspReference,
        boolean dunningRequired,
        String compensationReason,
        Instant updatedAt
    ) {
        public static PaymentTransactionResponse from(PaymentHoldRecord hold) {
            return new PaymentTransactionResponse(
                hold.paymentId(),
                hold.tenantId(),
                hold.walletId(),
                hold.mandateId(),
                hold.sessionId(),
                hold.cdrId(),
                hold.driverRef(),
                hold.preAuthMinor(),
                hold.settledMinor(),
                hold.currency(),
                hold.state(),
                hold.pspReference(),
                hold.dunningRequired(),
                hold.compensationReason(),
                hold.updatedAt()
            );
        }
    }

    public record OutboxSnapshotResponse(
        String tenantId,
        List<OutboxEventRecord> events
    ) {
    }
}
