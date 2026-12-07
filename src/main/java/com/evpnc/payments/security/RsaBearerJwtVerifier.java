package com.evpnc.payments.security;

import java.nio.charset.StandardCharsets;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

public class RsaBearerJwtVerifier implements BearerJwtVerifier {

    private final RSAPublicKey rsaPublicKey;
    private final ObjectMapper objectMapper;

    public RsaBearerJwtVerifier(RSAPublicKey rsaPublicKey, ObjectMapper objectMapper) {
        this.rsaPublicKey = rsaPublicKey;
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @Override
    public JwtAccessClaims verify(String authorizationHeader, Instant now) {
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            throw new PaymentsAuthenticationException("Missing or invalid Bearer Authorization header");
        }
        String token = authorizationHeader.substring("Bearer ".length()).trim();
        String[] parts = token.split("\\.");
        if (parts.length != 3 || parts[0].isBlank() || parts[1].isBlank() || parts[2].isBlank()) {
            throw new PaymentsAuthenticationException("Malformed JWT access token");
        }

        JsonNode header = decodeJson(parts[0], "JWT header");
        String alg = text(header, "alg");
        if (alg == null || "none".equalsIgnoreCase(alg)) {
            throw new PaymentsAuthenticationException("Missing or disallowed JWT alg");
        }
        if (rsaPublicKey == null) {
            throw new PaymentsAuthenticationException("JWT verification key not configured");
        }
        if (!"RS256".equals(alg)) {
            throw new PaymentsAuthenticationException("JWT alg must be RS256");
        }
        verifyRsaSignature(parts[0] + "." + parts[1], parts[2], rsaPublicKey);

        JsonNode claims = decodeJson(parts[1], "JWT claims");
        JsonNode expNode = claims.get("exp");
        if (expNode == null || !expNode.canConvertToLong()) {
            throw new PaymentsAuthenticationException("JWT missing exp claim");
        }
        if (expNode.asLong() <= now.getEpochSecond()) {
            throw new PaymentsAuthenticationException("JWT access token has expired");
        }

        String subject = text(claims, "sub");
        if (subject == null || subject.isBlank()) {
            throw new PaymentsAuthenticationException("JWT missing sub claim");
        }

        Set<String> roles = new LinkedHashSet<>();
        addArrayValues(claims.get("roles"), roles);
        addArrayValues(claims.get("authorities"), roles);

        Set<String> scopes = new LinkedHashSet<>();
        addScopeString(text(claims, "scope"), scopes);
        addArrayValues(claims.get("scp"), scopes);

        if (roles.isEmpty() && scopes.isEmpty()) {
            throw new PaymentsAuthenticationException("JWT missing roles or scope claims");
        }

        String tenantClaim = text(claims, "tenant_id");
        if (tenantClaim == null) {
            tenantClaim = text(claims, "tid");
        }

        String x5tS256 = null;
        JsonNode cnf = claims.get("cnf");
        if (cnf != null && cnf.isObject()) {
            x5tS256 = text(cnf, "x5t#S256");
        }

        return new JwtAccessClaims(
            subject,
            Set.copyOf(roles),
            Set.copyOf(scopes),
            Optional.ofNullable(tenantClaim),
            Optional.ofNullable(x5tS256)
        );
    }

    private JsonNode decodeJson(String encoded, String label) {
        try {
            return objectMapper.readTree(Base64.getUrlDecoder().decode(encoded));
        } catch (RuntimeException ex) {
            throw new PaymentsAuthenticationException("Invalid " + label, ex);
        }
    }

    private static void verifyRsaSignature(String signingInput, String sigB64, RSAPublicKey publicKey) {
        try {
            byte[] sigBytes = Base64.getUrlDecoder().decode(sigB64);
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initVerify(publicKey);
            signature.update(signingInput.getBytes(StandardCharsets.US_ASCII));
            if (!signature.verify(sigBytes)) {
                throw new PaymentsAuthenticationException("Invalid JWT signature");
            }
        } catch (PaymentsAuthenticationException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new PaymentsAuthenticationException("JWT signature verification failed", ex);
        }
    }

    private static void addArrayValues(JsonNode node, Set<String> out) {
        if (node != null && node.isArray()) {
            for (JsonNode entry : node) {
                if (entry.isString() && !entry.asString().isBlank()) {
                    out.add(entry.asString().trim());
                }
            }
        }
    }

    private static void addScopeString(String scope, Set<String> out) {
        if (scope != null) {
            for (String item : scope.split("\\s+")) {
                if (!item.isBlank()) {
                    out.add(item.trim());
                }
            }
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode child = node.get(field);
        return child != null && child.isString() ? child.asString() : null;
    }
}
