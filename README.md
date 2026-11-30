# EV_PNC_payments

Java 26 + Spring Boot 4.1.2 orchestrated payment saga (authorize -> CDR capture -> refund) with `paymentId` PSP idempotency and `ev.payment.payment-state-changed.v1` outbox.

```bash
./gradlew clean check --no-daemon
```
