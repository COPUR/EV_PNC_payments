package com.evpnc.payments.wallet;

public record WalletEventPayload(
    String walletId,
    String contractId,
    String vehicleRef,
    String driverRef,
    WalletStatus status,
    long perTxCapMinor,
    long dailyCapMinor,
    String currency
) {
}
