package com.evpnc.payments.wallet;

import java.time.Instant;

public record ContractWallet(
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
    String currency,
    WalletStatus status,
    Instant expiresAt,
    Instant revokedAt,
    Instant updatedAt
) {
}
