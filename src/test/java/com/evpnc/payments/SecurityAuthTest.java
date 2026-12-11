package com.evpnc.payments;

import com.evpnc.payments.api.PaymentController;
import com.evpnc.payments.api.PaymentExceptionHandler;
import com.evpnc.payments.client.PaymentIntegrationClients;
import com.evpnc.payments.outbox.InMemoryOutboxRepository;
import com.evpnc.payments.outbox.KafkaOutboxPublisher;
import com.evpnc.payments.outbox.OutboxRelayService;
import com.evpnc.payments.psp.DryRunPspAdapter;
import com.evpnc.payments.security.BearerJwtAuthFilter;
import com.evpnc.payments.service.PaymentOrchestrationService;
import com.evpnc.payments.store.InMemoryPaymentRepository;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.ObjectMapper;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SecurityAuthTest {
    private static final String ISS = "https://auth.evpnc.local", AUD = "evpnc-consent-decision";
    @Test
    void defaultAppConfigEnablesAuthAndFilterEnforcesRs256ScopesTenantAndRotation() throws Exception {
        assertTrue(Files.readString(Path.of("src/main/resources/application.yml")).contains("CON_AUTH_ENABLED:true"));
        RSAKey k1 = new RSAKeyGenerator(2048).keyID("kid-1").generate();
        RSAKey k2 = new RSAKeyGenerator(2048).keyID("kid-2").generate();
        AtomicReference<String> jwks = new AtomicReference<>(new JWKSet(k1.toPublicJWK()).toString());
        HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        srv.createContext("/jwks", ex -> {
            byte[] b = jwks.get().getBytes(StandardCharsets.UTF_8); ex.sendResponseHeaders(200, b.length);
            try (var os = ex.getResponseBody()) { os.write(b); }
        }); srv.start(); try { Instant base = Instant.parse("2026-12-07T08:00:00Z");
            AtomicReference<Instant> now = new AtomicReference<>(base); Clock clk = new Clock() {
                @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
                @Override public Clock withZone(ZoneId z) { return this; }
                @Override public Instant instant() { return now.get(); }
            }; ObjectMapper om = new ObjectMapper(); var outRepo = new InMemoryOutboxRepository(clk);
            var svc = new PaymentOrchestrationService(new InMemoryPaymentRepository(), outRepo,
                    new DryRunPspAdapter("dry-run", "local", false, "", ""),
                    new PaymentIntegrationClients("", "", om, 1000L, true), om, clk, null, "", 150000L, "", 3, 1L, 0);
            var pub = new KafkaOutboxPublisher(om, "", "c", 100, 100, 100, 100, 10);
            var relay = new OutboxRelayService(outRepo, pub, clk, List.of("payments"), false, 500, 10, 10, 500, 5000);
            var bf = new StaticListableBeanFactory(); bf.addBean("clock", clk);
            var filter = new BearerJwtAuthFilter(om, clk, true,
                    "http://127.0.0.1:" + srv.getAddress().getPort() + "/jwks", ISS, AUD, 60L);
            MockMvc mvc = MockMvcBuilders.standaloneSetup(new PaymentController(svc, relay, om))
                    .setControllerAdvice(new PaymentExceptionHandler(bf.getBeanProvider(Clock.class)))
                    .addFilters(filter).build();
            mvc.perform(get("/v1/payments").header("X-Tenant-Id", "t1")).andExpect(status().isUnauthorized())
                    .andExpect(header().string("WWW-Authenticate", containsString("Bearer")))
                    .andExpect(content().contentType("application/problem+json"));
            mvc.perform(get("/v1/payments").header("Authorization", "DPoP x").header("X-Tenant-Id", "t1"))
                    .andExpect(status().isUnauthorized());
            SignedJWT hs = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims(base, "payments:read", "t1", ISS,
                    AUD));
            hs.sign(new MACSigner("01234567890123456789012345678901".getBytes(StandardCharsets.UTF_8)));
            getTok(mvc, hs.serialize(), "t1").andExpect(status().isUnauthorized());
            getTok(mvc, sign(k1, claims(base.minusSeconds(120), "payments:read", "t1", ISS, AUD)), "t1")
                    .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.code").value("TOKEN_EXPIRED"));
            getTok(mvc, sign(k1, claims(base, "payments:read", "t1", "https://bad", AUD)), "t1")
                    .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.code").value("INVALID_ISSUER"));
            getTok(mvc, sign(k1, claims(base, "payments:read", "t1", ISS, "wrong-aud")), "t1")
                    .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.code").value("INVALID_AUDIENCE"));
            mvc.perform(post("/v1/payments/authorize").header("Authorization", "Bearer " + sign(k1,
                    claims(base, "payments:read", "t1", ISS, AUD))).header("X-Tenant-Id", "t1")
                    .contentType("application/json").content("{}")).andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.code").value("INSUFFICIENT_SCOPE"));
            getTok(mvc, sign(k1, claims(base, "payments:read", "other", ISS, AUD)), "t1")
                    .andExpect(status().isForbidden()).andExpect(jsonPath("$.code").value("TENANT_MISMATCH"));
            getTok(mvc, sign(k1, claims(base, "payments:read", "t1", ISS, AUD)), "t1").andExpect(status().isOk());
            assertFalse(new PaymentIntegrationClients("", "", om, 1000L).isConsentAllowed(
                    "t1", "d1", "hubject", "CHARGING-AUTHORISATION", null, "c1", null));
            JWTClaimsSet arrClaims = new JWTClaimsSet.Builder().issuer(ISS).audience(AUD).subject("op")
                    .expirationTime(Date.from(base.plusSeconds(30))).notBeforeTime(Date.from(base.minusSeconds(10)))
                    .claim("scope", List.of("payments:read")).claim("tenant_id", "t1").build();
            getTok(mvc, sign(k1, arrClaims), "t1").andExpect(status().isOk());
            jwks.set(new JWKSet(k2.toPublicJWK()).toString()); now.set(base.plusSeconds(12));
            getTok(mvc, sign(k2, claims(base.plusSeconds(12), "payments:read", "t1", ISS, AUD)), "t1")
                    .andExpect(status().isOk()); } finally { srv.stop(0); } }
    private static ResultActions getTok(MockMvc m, String tok, String t) throws Exception {
        return m.perform(get("/v1/payments").header("Authorization", "Bearer " + tok).header("X-Tenant-Id", t)); }
    private static JWTClaimsSet claims(Instant b, String sc, String t, String iss, String aud) {
        return new JWTClaimsSet.Builder().issuer(iss).audience(aud).subject("op").expirationTime(Date.from(
                b.plusSeconds(30))).notBeforeTime(Date.from(b.minusSeconds(10))).claim("scope", sc)
                .claim("tenant_id", t).build(); }
    private static String sign(RSAKey k, JWTClaimsSet c) throws Exception {
        SignedJWT j = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(k.getKeyID()).build(), c);
        j.sign(new RSASSASigner(k)); return j.serialize(); }
}
