package com.evpnc.payments.security;

import com.evpnc.payments.api.PaymentExceptionHandler;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jose.jwk.JWK;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.text.ParseException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Date;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

/** Enforces RS256 Bearer JWT auth, scopes, and {@code tenant_id} match on {@code /v1/**}. {@code DPoP} rejected. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class BearerJwtAuthFilter extends OncePerRequestFilter {
    private final ObjectMapper mapper;
    private final Clock clock;
    private final boolean enabled;
    private final String jwksUri, issuerUri, audience;
    private final long skewSec;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private volatile CachedJwks cached;
    @Autowired public BearerJwtAuthFilter(ObjectMapper m, ObjectProvider<Clock> cp,
            @Value("${payments.auth.enabled:true}") boolean en, @Value("${payments.auth.jwks-uri:}") String jw,
            @Value("${payments.auth.issuer-uri:}") String iss,
            @Value("${payments.auth.audience:evpnc-consent-decision}") String aud,
            @Value("${payments.auth.clock-skew-seconds:60}") long skew) {
        this(m, cp.getIfAvailable(Clock::systemUTC), en, jw, iss, aud, skew); }
    public BearerJwtAuthFilter(ObjectMapper m, Clock clk, boolean en, String jw, String iss, String aud, long skew) {
        this.mapper = Objects.requireNonNull(m); this.clock = Objects.requireNonNull(clk); this.enabled = en;
        this.jwksUri = jw == null ? "" : jw.trim(); this.issuerUri = iss == null ? "" : iss.trim();
        this.audience = aud == null ? "" : aud.trim(); this.skewSec = Math.max(0L, skew); }
    @Override protected boolean shouldNotFilter(HttpServletRequest req) {
        String u = req.getRequestURI(); return u == null || (!u.startsWith("/v1/") && !u.startsWith("/api/v1/")); }
    @Override protected void doFilterInternal(
            HttpServletRequest req, HttpServletResponse res, FilterChain chain) throws ServletException, IOException {
        if (!enabled) { chain.doFilter(req, res); return; } String auth = req.getHeader(HttpHeaders.AUTHORIZATION);
        String tok = (auth != null && auth.startsWith("Bearer ")) ? auth.substring(7).trim() : "";
        if (tok.isEmpty() && rej(req, res, HttpStatus.UNAUTHORIZED, "MISSING_BEARER_TOKEN", true)) { return; }
        JWTClaimsSet c = parseAndVerify(tok);
        if (c == null && rej(req, res, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN", true)) { return; }
        Instant now = clock.instant(); Date exp = c.getExpirationTime(), nbf = c.getNotBeforeTime();
        if ((exp == null || exp.toInstant().plusSeconds(skewSec).isBefore(now))
                && rej(req, res, HttpStatus.UNAUTHORIZED, "TOKEN_EXPIRED", true)) { return; }
        if (nbf != null && nbf.toInstant().minusSeconds(skewSec).isAfter(now)
                && rej(req, res, HttpStatus.UNAUTHORIZED, "TOKEN_NOT_YET_VALID", true)) { return; }
        if ((issuerUri.isBlank() || !issuerUri.equals(c.getIssuer()))
                && rej(req, res, HttpStatus.UNAUTHORIZED, "INVALID_ISSUER", true)) { return; }
        if ((audience.isBlank() || c.getAudience() == null || !c.getAudience().contains(audience))
                && rej(req, res, HttpStatus.UNAUTHORIZED, "INVALID_AUDIENCE", true)) { return; }
        String u = req.getRequestURI();
        String reqSc = (u != null && (u.startsWith("/v1/payments") || u.startsWith("/api/v1/payments")))
                ? ("GET".equalsIgnoreCase(req.getMethod()) ? "payments:read" : "payments:write") : null;
        Object scObj = c.getClaim("scope");
        Set<String> sc = new HashSet<>();
        if (scObj instanceof Collection<?> col) {
            for (Object it : col) { if (it != null && !String.valueOf(it).isBlank()) {
                sc.add(String.valueOf(it).trim()); } }
        } else if (scObj != null) {
            for (String p : String.valueOf(scObj).split("\\s+")) {
                if (!p.isBlank()) { sc.add(p.trim()); } } }
        if (reqSc != null && !sc.contains(reqSc)
                && rej(req, res, HttpStatus.FORBIDDEN, "INSUFFICIENT_SCOPE", false)) { return; }
        String hdrT = req.getHeader("X-Tenant-Id"); Object ct = c.getClaim("tenant_id");
        String tokT = ct == null ? "" : String.valueOf(ct).trim();
        if ((tokT.isBlank() || (hdrT != null && !hdrT.isBlank() && !tokT.equalsIgnoreCase(hdrT.trim())))
                && rej(req, res, HttpStatus.FORBIDDEN, "TENANT_MISMATCH", false)) { return; }
        chain.doFilter(req, res); }
    private JWTClaimsSet parseAndVerify(String token) { try { SignedJWT jwt = SignedJWT.parse(token);
            if (!JWSAlgorithm.RS256.equals(jwt.getHeader().getAlgorithm())) { return null; }
            String kid = jwt.getHeader().getKeyID(); JWKSet set = fetchJwks(kid, false);
            if (set == null) { return null; } if (!verify(jwt, set, kid)) {
                if (kid == null || hasKid(set, kid)) { return null; }
                set = fetchJwks(kid, true); if (set == null || !verify(jwt, set, kid)) { return null; } }
            return jwt.getJWTClaimsSet(); } catch (ParseException | JOSEException ex) { return null; } }
    private static boolean verify(SignedJWT jwt, JWKSet set, String kid) throws JOSEException {
        for (JWK k : set.getKeys()) { if (k instanceof RSAKey rsa && (kid == null || kid.equals(rsa.getKeyID()))
                    && jwt.verify(new RSASSAVerifier(rsa))) { return true; } } return false; }
    private static boolean hasKid(JWKSet set, String kid) {
        return set.getKeys().stream().anyMatch(k -> kid.equals(k.getKeyID())); }
    private JWKSet fetchJwks(String kid, boolean force) {
        if (jwksUri.isBlank()) { return null; } Instant now = clock.instant(); CachedJwks cur = this.cached;
        if (cur != null && cur.exp().isAfter(now) && (!force || (kid != null && hasKid(cur.set(), kid))
                || cur.fetched().plusSeconds(10L).isAfter(now))) { return cur.set(); } try {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(jwksUri))
                    .timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() != 200) { return null; } JWKSet loaded = JWKSet.parse(r.body());
            this.cached = new CachedJwks(loaded, now, now.plusSeconds(300L)); return loaded;
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); return null; }
        catch (IOException | ParseException | IllegalArgumentException ex) { return null; } }
    private boolean rej(HttpServletRequest q, HttpServletResponse r, HttpStatus st, String c, boolean w)
            throws IOException {
        if (w) { r.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"evpnc-consent\", error=\"invalid_token\""); }
        r.setStatus(st.value()); r.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        r.getWriter().write(mapper.writeValueAsString(PaymentExceptionHandler.problemMap(
                st, c, c, null, q.getHeader("X-Correlation-Id"), q.getRequestURI(), clock.instant()))); return true; }
    private record CachedJwks(JWKSet set, Instant fetched, Instant exp) { }
}
