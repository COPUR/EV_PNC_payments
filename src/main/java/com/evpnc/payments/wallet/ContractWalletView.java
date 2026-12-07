package com.evpnc.payments.wallet;

import java.time.Instant;

public record ContractWalletView(
    String walletId,
    String tenantId,
    String contractId,
    String emaid,
    String vehicleRef,
    String driverRef,
    String consentGrantId,
    String mandateId,
    long perTxCapMinor,
    long dailyCapMinor,
    long dailySpentMinor,
    long remainingDailyCapMinor,
    String currency,
    WalletStatus status,
    Instant expiresAt,
    Instant revokedAt,
    Instant updatedAt
) {
    public static ContractWalletView from(ContractWallet wallet, long dailySpentMinor) {
        long remaining = Math.max(0L, wallet.dailyCapMinor() - dailySpentMinor);
        return new ContractWalletView(
            wallet.walletId(),
            wallet.tenantId(),
            wallet.contractId(),
            wallet.emaid(),
            wallet.vehicleRef(),
            wallet.driverRef(),
            wallet.consentGrantId(),
            wallet.mandateId(),
            wallet.perTxCapMinor(),
            wallet.dailyCapMinor(),
            dailySpentMinor,
            remaining,
            wallet.currency(),
            wallet.status(),
            wallet.expiresAt(),
            wallet.revokedAt(),
            wallet.updatedAt()
        );
    }
}
