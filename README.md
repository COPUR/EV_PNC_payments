# EV_PNC_payments

**Owning squad:** `payments` squad (`payments-agent`)

Java 26 + Spring Boot 4.1.2 (Gradle `9.8.2`, zero Kotlin per `ADR-0012 rev 0.4`) orchestrated payment saga (`AUTHORIZED -> CAPTURED | REFUNDED`) with `paymentId` PSP idempotency and `ev.payment.payment-state-changed.v1` transactional outbox (`X-12` Wave 2 commercial repository).

## Walking Skeleton Overview

```mermaid
flowchart LR
    Client["Caller / Smoke Test"] --> Health["Actuator Health Probes\n/actuator/health\n/liveness | /readiness"]
    Client --> Saga["PaymentSagaService\n(Spring Boot 4.1.2 / Java 26)"]
    Saga -->|"authorize(paymentId)"| Auth["AUTHORIZED"]
    Auth -->|"captureFromCdr(paymentId)"| Cap["CAPTURED"]
    Cap -->|"refund(paymentId)"| Ref["REFUNDED"]
    Saga -->|"transactional outbox"| Outbox["ev.payment.payment-state-changed.v1"]
```

## Prerequisites

- JDK 26 (Temurin / Oracle JDK 26)
- Gradle Wrapper (`./gradlew`, pinned to Gradle `9.8.2`)

## How to Run

Start the service locally on port `8080`:

```bash
./gradlew bootRun --no-daemon
```

Verify health and Kubernetes probes once running:

```bash
curl -fsS http://localhost:8080/actuator/health
curl -fsS http://localhost:8080/actuator/health/liveness
curl -fsS http://localhost:8080/actuator/health/readiness
```

Build and run with Docker:

```bash
./gradlew bootJar --no-daemon
docker build -t ev-pnc-payments:local .
docker run --rm -p 8080:8080 ev-pnc-payments:local
```

## How to Test

Run the full verification suite (Checkstyle lint, unit tests, and end-to-end walking skeleton smoke test):

```bash
./gradlew clean check --no-daemon
```

Run only tests or only the end-to-end smoke test:

```bash
./gradlew test --no-daemon
./gradlew test --tests '*SmokeTest' --no-daemon
```

Run only Checkstyle lint:

```bash
./gradlew checkstyleMain checkstyleTest --no-daemon
```

## CI Checks on Every Pull Request

- `ci` (`.github/workflows/ci.yml`): runs `./gradlew clean check --no-daemon` (Checkstyle lint, unit tests, and `PaymentsWalkingSkeletonSmokeTest`).
- `auditor` (`.github/workflows/auditor.yml`): runs gitleaks secrets scan (`.gitleaks.toml` + shared EV_PNC rules), repository hygiene checks, and the `ci-approver` merge gate.
- `review` (`.github/workflows/review.yml`): runs the CI review agent verdict check.

## License

Apache-2.0.
