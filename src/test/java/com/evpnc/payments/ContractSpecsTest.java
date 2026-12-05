package com.evpnc.payments;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.evpnc.payments.wallet.CaptureCompensatedException;
import com.evpnc.payments.wallet.CommandMetadata;
import com.evpnc.payments.wallet.ContractWalletSagaService;
import com.evpnc.payments.wallet.ContractWalletSagaService.CaptureCdrCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.PreAuthCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RefundCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RegisterWalletCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.ReleaseCommand;
import com.evpnc.payments.wallet.ContractWalletSagaService.RevokeWalletCommand;
import com.evpnc.payments.wallet.OutboxEventRecord;
import com.evpnc.payments.wallet.PspGatewayException;
import com.evpnc.payments.wallet.PspGatewayPort;
import com.evpnc.payments.wallet.StubPspGatewayAdapter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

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
    void allSevenEmittedOutboxEventsStrictlyConformToAsyncApi30Schemas() throws IOException {
        Map<String, Object> doc = new Yaml().load(Files.readString(Path.of("asyncapi/payment-events-v1.yaml")));
        Map<String, Object> components = (Map<String, Object>) doc.get("components");
        Map<String, Object> messages = (Map<String, Object>) components.get("messages");
        Map<String, Object> schemas = (Map<String, Object>) components.get("schemas");
        Map<String, Object> headerSchema = (Map<String, Object>) schemas.get("CloudEventHeaders");
        Map<String, Object> walletSchema = (Map<String, Object>) schemas.get("WalletEventPayload");
        Map<String, Object> paymentSchema = (Map<String, Object>) schemas.get("PaymentEventPayload");

        AtomicBoolean failNextCapture = new AtomicBoolean(false);
        PspGatewayPort psp = new StubPspGatewayAdapter() {
            @Override
            public String capture(String paymentId, String pspRef, long finalMinor, String currency) {
                if (failNextCapture.get()) {
                    throw new PspGatewayException("psp_declined");
                }
                return super.capture(paymentId, pspRef, finalMinor, currency);
            }
        };
        Instant fixed = Instant.parse("2026-12-05T10:00:00Z");
        var service = new ContractWalletSagaService(psp, Clock.fixed(fixed, ZoneOffset.UTC));
        String trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        String tenant = "cpo-schema-01";

        service.registerWallet(new CommandMetadata(tenant, "idem-s-1", "req-1", trace),
            new RegisterWalletCommand("wlt-s1", "ctr-s1", "TR-EVC-100001", "veh-s1",
                "drv-s1", "grt-s1", "mnd-s1", 10_000L, 50_000L, "TRY", null));
        service.preAuthorize(new CommandMetadata(tenant, "idem-s-2", "req-2", trace), "wlt-s1",
            new PreAuthCommand("pay-s1", "mnd-s1", "sess-1", 5_000L, "TRY"));
        service.captureFromCdr(new CommandMetadata(tenant, "idem-s-3", "req-3", trace), "pay-s1",
            new CaptureCdrCommand("cdr-s1", 4_000L));
        service.refundCapturedPayment(new CommandMetadata(tenant, "idem-s-4", "req-4", trace), "pay-s1",
            new RefundCommand("cdr_credit"));

        service.preAuthorize(new CommandMetadata(tenant, "idem-s-5", "req-5", trace), "wlt-s1",
            new PreAuthCommand("pay-s2", "mnd-s1", "sess-2", 5_000L, "TRY"));
        service.releasePreAuthorization(new CommandMetadata(tenant, "idem-s-6", "req-6", trace), "pay-s2",
            new ReleaseCommand("session_cancelled"));

        service.preAuthorize(new CommandMetadata(tenant, "idem-s-7", "req-7", trace), "wlt-s1",
            new PreAuthCommand("pay-s3", "mnd-s1", "sess-3", 5_000L, "TRY"));
        failNextCapture.set(true);
        assertThrows(CaptureCompensatedException.class, () -> service.captureFromCdr(
            new CommandMetadata(tenant, "idem-s-8", "req-8", trace), "pay-s3",
            new CaptureCdrCommand("cdr-s3", 4_500L)));
        service.revokeWallet(new CommandMetadata(tenant, "idem-s-9", "req-9", trace), "wlt-s1",
            new RevokeWalletCommand("driver_revoked"));

        ObjectMapper mapper = JsonMapper.builder().build();
        List<OutboxEventRecord> events = service.outboxSnapshot(tenant);
        assertEquals(9, events.size());

        Set<String> observedMessageTypes = new HashSet<>();
        for (OutboxEventRecord ev : events) {
            observedMessageTypes.add(ev.eventType());
            assertTrue(messages.containsKey(ev.eventType()), "AsyncAPI must define message " + ev.eventType());
            JsonNode headersJson = mapper.readTree(mapper.writeValueAsString(ev.headers()));
            assertMatchesSchema(headersJson, headerSchema);

            JsonNode payloadJson = mapper.readTree(ev.payloadJson());
            Map<String, Object> targetSchema = ev.eventType().startsWith("ContractWallet")
                ? walletSchema
                : paymentSchema;
            assertMatchesSchema(payloadJson, targetSchema);
        }

        assertEquals(
            Set.of(
                "ContractWalletActivated",
                "ContractWalletRevoked",
                "PaymentPreAuthorized",
                "PaymentCaptured",
                "PaymentPreAuthReleased",
                "PaymentCaptureCompensated",
                "PaymentRefunded"
            ),
            observedMessageTypes
        );
    }

    @SuppressWarnings("unchecked")
    private static void assertMatchesSchema(JsonNode node, Map<String, Object> schema) {
        assertTrue(node.isObject(), "Payload/headers must be JSON object");
        List<String> required = (List<String>) schema.get("required");
        Map<String, Object> props = (Map<String, Object>) schema.get("properties");
        for (String req : required) {
            assertTrue(node.has(req) && !node.get(req).isNull(), "Missing required field: " + req);
        }
        if (Boolean.FALSE.equals(schema.get("additionalProperties"))) {
            node.propertyNames().forEach(field ->
                assertTrue(props.containsKey(field), "Unexpected additional property: " + field)
            );
        }
        for (Map.Entry<String, Object> entry : props.entrySet()) {
            String field = entry.getKey();
            if (!node.has(field) || node.get(field).isNull()) {
                continue;
            }
            Map<String, Object> propSchema = (Map<String, Object>) entry.getValue();
            JsonNode val = node.get(field);
            if (propSchema.containsKey("const")) {
                assertEquals(String.valueOf(propSchema.get("const")), val.asString());
            }
            if (propSchema.containsKey("enum")) {
                List<String> allowed = ((List<Object>) propSchema.get("enum")).stream()
                    .map(String::valueOf)
                    .toList();
                assertTrue(allowed.contains(val.asString()),
                    "Invalid enum value '" + val.asString() + "' for " + field + " allowed=" + allowed);
            }
            if (propSchema.containsKey("pattern")) {
                assertTrue(val.asString().matches(String.valueOf(propSchema.get("pattern"))),
                    "Pattern mismatch for " + field);
            }
            Object typeObj = propSchema.get("type");
            if ("integer".equals(typeObj)) {
                assertTrue(val.isIntegralNumber(), "Expected integer for " + field);
            } else if ("boolean".equals(typeObj)) {
                assertTrue(val.isBoolean(), "Expected boolean for " + field);
            } else if ("string".equals(typeObj)) {
                assertTrue(val.isString(), "Expected string for " + field);
            }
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
