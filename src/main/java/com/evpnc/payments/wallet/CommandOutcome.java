package com.evpnc.payments.wallet;

public record CommandOutcome<T>(T result, boolean replayed) {
}
