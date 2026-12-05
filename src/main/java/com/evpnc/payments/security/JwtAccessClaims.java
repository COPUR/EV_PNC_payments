package com.evpnc.payments.security;

import java.util.Optional;
import java.util.Set;

public record JwtAccessClaims(
    String subject,
    Set<String> roles,
    Set<String> scopes,
    Optional<String> tenantId,
    Optional<String> certThumbprint
) {
}
