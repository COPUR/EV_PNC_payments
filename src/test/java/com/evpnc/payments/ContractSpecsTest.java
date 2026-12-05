package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

class ContractSpecsTest {

    private static final Set<String> FORBIDDEN_PII_FIELDS = Set.of(
        "tckn",
        "vin",
        "iban",
        "cardpan",
        "pan",
        "licenseplate",
        "email",
        "phone"
    );

    @Test
    @SuppressWarnings("unchecked")
    void openApi31ContractDefinesWalletEndpointsHeadersAndZeroPii() throws IOException {
        Path specPath = Path.of("openapi/contract-wallet-v1.yaml");
        assertTrue(Files.exists(specPath), "openapi/contract-wallet-v1.yaml must exist");
        String raw = Files.readString(specPath);

        Yaml yaml = new Yaml();
        Map<String, Object> doc = yaml.load(raw);
        assertEquals("3.1.0", doc.get("openapi"));
        Map<String, Object> paths = (Map<String, Object>) doc.get("paths");
        assertNotNull(paths);
        assertTrue(paths.containsKey("/v1/contract-wallets"));
        assertTrue(paths.containsKey("/v1/contract-wallets/{walletId}"));
        assertTrue(paths.containsKey("/v1/contract-wallets/{walletId}/revoke"));
        assertTrue(paths.containsKey("/v1/contract-wallets/{walletId}/pre-auth"));
        assertTrue(paths.containsKey("/v1/payments/{paymentId}"));
        assertTrue(paths.containsKey("/v1/payments/{paymentId}/capture"));
        assertTrue(paths.containsKey("/v1/payments/{paymentId}/release"));
        assertTrue(paths.containsKey("/v1/payments/{paymentId}/refund"));
        assertTrue(paths.containsKey("/v1/payments/outbox"));

        assertTrue(raw.contains("X-Tenant-Id"));
        assertTrue(raw.contains("Idempotency-Key"));
        assertTrue(raw.contains("traceparent"));
        assertTrue(raw.contains("application/problem+json"));
        assertTrue(raw.contains("ProblemDetails"));

        Set<String> propertyNames = collectSchemaPropertyNames(doc);
        for (String forbidden : FORBIDDEN_PII_FIELDS) {
            assertFalse(propertyNames.contains(forbidden), "PII field forbidden in OpenAPI schema: " + forbidden);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void asyncApi30ContractDefinesCloudEventsAndCompactedTopics() throws IOException {
        Path specPath = Path.of("asyncapi/payment-events-v1.yaml");
        assertTrue(Files.exists(specPath), "asyncapi/payment-events-v1.yaml must exist");
        String raw = Files.readString(specPath);

        Yaml yaml = new Yaml();
        Map<String, Object> doc = yaml.load(raw);
        assertEquals("3.0.0", doc.get("asyncapi"));
        Map<String, Object> channels = (Map<String, Object>) doc.get("channels");
        assertNotNull(channels);
        assertTrue(channels.containsKey("walletStateChanged"));
        assertTrue(channels.containsKey("paymentStateChanged"));
        assertTrue(channels.containsKey("paymentStateChangedDlt"));

        assertTrue(raw.contains("ev.payment.wallet-state-changed.v1"));
        assertTrue(raw.contains("ev.payment.payment-state-changed.v1"));
        assertTrue(raw.contains("ce_id"));
        assertTrue(raw.contains("ce_type"));
        assertTrue(raw.contains("traceparent"));
        assertTrue(raw.contains("mandateid"));

        Set<String> propertyNames = collectSchemaPropertyNames(doc);
        for (String forbidden : FORBIDDEN_PII_FIELDS) {
            assertFalse(propertyNames.contains(forbidden), "PII field forbidden in AsyncAPI schema: " + forbidden);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aspApiManifestMatchesSchemaAndReferencesValidSpecs() throws IOException {
        Path manifestPath = Path.of("api-manifest.yaml");
        assertTrue(Files.exists(manifestPath), "api-manifest.yaml must exist");
        String raw = Files.readString(manifestPath);

        Yaml yaml = new Yaml();
        Map<String, Object> doc = yaml.load(raw);
        assertEquals("1.0.0", doc.get("schemaVersion"));
        assertEquals("ev-pnc-platform", doc.get("product"));

        Map<String, Object> service = (Map<String, Object>) doc.get("service");
        assertEquals("ev-pnc-payments", service.get("id"));
        assertEquals("payments", service.get("ownerSquad"));
        assertEquals("COPUR/EV_PNC_payments", service.get("repository"));

        String readme = Files.readString(Path.of("README.md"));
        assertTrue(readme.contains("## 4. Architecture Vision (BDAT)"));
        assertTrue(readme.contains("api-manifest.yaml"));

        List<Map<String, Object>> interfaces = (List<Map<String, Object>>) doc.get("interfaces");
        assertEquals(2, interfaces.size());
        for (Map<String, Object> iface : interfaces) {
            String id = (String) iface.get("id");
            String specPath = (String) iface.get("specPath");
            assertTrue(Files.exists(Path.of(specPath)), "Referenced spec must exist: " + specPath);
            assertTrue(readme.contains(id), "README exposed-services table must list " + id);
            assertTrue(readme.contains(specPath), "README exposed-services table must link " + specPath);
        }
    }

    @SuppressWarnings("unchecked")
    private static Set<String> collectSchemaPropertyNames(Map<String, Object> doc) {
        Set<String> names = new HashSet<>();
        Map<String, Object> components = (Map<String, Object>) doc.get("components");
        if (components == null) {
            return names;
        }
        Map<String, Object> schemas = (Map<String, Object>) components.get("schemas");
        if (schemas == null) {
            return names;
        }
        for (Object schemaObj : schemas.values()) {
            if (schemaObj instanceof Map<?, ?> schemaMap) {
                Object propsObj = schemaMap.get("properties");
                if (propsObj instanceof Map<?, ?> propsMap) {
                    for (Object key : propsMap.keySet()) {
                        names.add(String.valueOf(key).toLowerCase());
                    }
                }
            }
        }
        return names;
    }
}
