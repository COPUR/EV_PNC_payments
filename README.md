# EV_PNC_payments

Java 26 + Spring Boot 4.1.2 (Gradle `9.8.2`, zero Kotlin per `ADR-0012 rev 0.4`) orchestrated payment saga (`AUTHORIZED -> CAPTURED | REFUNDED`) with `paymentId` PSP idempotency and `ev.payment.payment-state-changed.v1` transactional outbox (`X-12` Wave 2 commercial repository).

## Verification
```bash
./gradlew clean check --no-daemon
```

Apache-2.0.
