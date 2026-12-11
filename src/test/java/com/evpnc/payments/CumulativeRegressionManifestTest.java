package com.evpnc.payments;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CumulativeRegressionManifestTest {
    @Test
    void mvp4ManifestCoversAllRequiredSuitesWithoutFailOrSkip() throws IOException {
        Path p = Path.of("regression/MVP-4.manifest");
        assertTrue(Files.isRegularFile(p), "regression/MVP-4.manifest must exist");
        List<String> lines = Files.readAllLines(p); String body = String.join("\n", lines);
        for (String req : List.of("[mvp4]", "[payments-cumulative-suites]", "EV-J4-CAPTURE",
                "PaymentSagaServiceTest | PASS", "CumulativeRegressionManifestTest | PASS",
                "SecurityAuthTest | PASS", "PaymentControllerIntegrationTest | PASS",
                "OutboxAndPspUnitTest | PASS", "PostgresRepositoriesTest | PASS")) {
            assertTrue(body.contains(req), "Missing manifest entry: " + req); }
        assertFalse(lines.stream().anyMatch(l -> l.contains("| FAIL") || l.contains("| SKIP"))); }
}
