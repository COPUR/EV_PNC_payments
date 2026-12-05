package com.evpnc.payments;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

public final class TestSecuritySupport {

    public static final KeyPair TEST_RSA_KEY_PAIR = generateRsaKeyPair();
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private TestSecuritySupport() {
    }

    public static String signedBearerToken(
        String subject,
        List<String> roles,
        List<String> scopes,
        String tenantId,
        String x5tS256,
        Instant expiresAt
    ) {
        try {
            Map<String, Object> header = Map.of("alg", "RS256", "typ", "JWT");
            Map<String, Object> claims = new LinkedHashMap<>();
            claims.put("sub", subject);
            if (roles != null && !roles.isEmpty()) {
                claims.put("roles", roles);
            }
            if (scopes != null && !scopes.isEmpty()) {
                claims.put("scope", String.join(" ", scopes));
            }
            if (tenantId != null) {
                claims.put("tenant_id", tenantId);
            }
            if (x5tS256 != null) {
                claims.put("cnf", Map.of("x5t#S256", x5tS256));
            }
            claims.put("exp", expiresAt.getEpochSecond());

            Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
            String encodedHeader = encoder.encodeToString(MAPPER.writeValueAsBytes(header));
            String encodedPayload = encoder.encodeToString(MAPPER.writeValueAsBytes(claims));
            String signingInput = encodedHeader + "." + encodedPayload;
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(TEST_RSA_KEY_PAIR.getPrivate());
            signature.update(signingInput.getBytes(StandardCharsets.US_ASCII));
            return "Bearer " + signingInput + "." + encoder.encodeToString(signature.sign());
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to sign test JWT", ex);
        }
    }

    private static KeyPair generateRsaKeyPair() {
        try {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            return generator.generateKeyPair();
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to generate RSA test keypair", ex);
        }
    }

    @TestConfiguration
    public static class TestJwtKeyConfig {

        @Bean
        public RSAPublicKey testJwtPublicKey() {
            return (RSAPublicKey) TEST_RSA_KEY_PAIR.getPublic();
        }
    }
}
