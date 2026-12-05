package com.evpnc.payments.security;

import java.time.Instant;

public interface BearerJwtVerifier {

    JwtAccessClaims verify(String authorizationHeader, Instant now);
}
