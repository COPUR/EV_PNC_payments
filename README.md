# EV_PNC_payments

Consented EV Plug&Charge contract wallet, per-transaction/daily spend caps, and PSP pre-auth/capture/release compensation saga (`X-12` / `EV-19` / `EV-08`) for EV Plug&Charge and roaming charging sessions.

## 1. Point of View and value pitch

- **Point of view:** Owned by the `PAY Payments` squad for upstream EV PnC roaming/session callers (`EV_PNC_ocpi-emsp`, `EV_PNC_planner`) and downstream settlement (`EV_PNC_invoicing`, `EV_PNC_loyalty`); enforces consented contract-wallet spend mandates server-side and isolates PSP protocols behind a strict anti-corruption layer.
- **Business value:** Prevents double-charging, unconsented sessions, over-cap fleet spending, and revenue leakage across Plug&Charge sessions (`EV-J2`) by failing closed on revoked/expired mandates, capping holds per transaction and UTC day, and compensating failed captures with automatic hold release and dunning triggers.
- **Product value:** Exposes an idempotent REST API (`openapi/contract-wallet-v1.yaml`) and CloudEvents-backed outbox (`asyncapi/payment-events-v1.yaml`) covering consented wallet registration, immediate revocation, pre-authorization, bounded CDR capture, explicit hold release, semantic refund, and capture-failure release compensation.

## 2. Exposed services and contracts

> **Automation notice:** Generated CI synchronization and manifest drift validation wait on the `PLT-76` two-repo pilot (`PLT-71` / `PLT-75`). The table below matches [`api-manifest.yaml`](api-manifest.yaml) on this branch.

| Service | Interface (REST / event / MCP) | Version | Exposure (public / partner / internal) | Spec (Swagger / OpenAPI / AsyncAPI / MCP) | ASP catalog |
|---|---|---|---|---|---|
| `contract-wallet-payments-v1` | REST | `1.0.0` (`latest`) | internal | [`openapi/contract-wallet-v1.yaml`](openapi/contract-wallet-v1.yaml) (OpenAPI `3.1.0`) | open — pending `PLT-76`; inventory tracked in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |
| `payment-events-v1` | event | `1.0.0` (`latest`) | internal | [`asyncapi/payment-events-v1.yaml`](asyncapi/payment-events-v1.yaml) (AsyncAPI `3.0.0`) | open — pending `PLT-76`; inventory tracked in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |

## 3. ASP registration (Api-Souq-Plus)

- **Manifest:** [`api-manifest.yaml`](api-manifest.yaml) (follows `PLT-70` Draft `2020-12` manifest structure; `COPUR/Api-Souq-Plus` `main` untouched until `PLT-76`).
- **Last registered:** static placeholder — `![ASP](https://img.shields.io/badge/ASP-pending--PLT--76-lightgrey)` `1.0.0` (`0.1.0` build) pending `PLT-76` GitHub App import.
- **How it stays current:** on every push to `main` and on every **release tag**, a GitHub App scoped to the `COPUR/Api-Souq-Plus` registry repo (no cross-repo write PATs) will open or update an idempotent per-service shard PR under `sources/<owner>/<repo>/` (OpenAPI 3.x stored as 3.1) and update the README badge and last-registered version/SHA in that registry or release PR.

## 4. Architecture Vision (BDAT)

- **Vision last reviewed:** `2026-12-05 Europe/Istanbul` — Business: pending `business-architect` review (`PAY-18`); Data: pending `data-architect` review (`PAY-18`); Application: `application-architect` (`PAY-18`); Technology: pending `technology-architect` and `cicd-devsecops` review. Next review due on `PAY-02` / post-loyalty payments depth pass.
- **ADRs and diagrams:** [`EV_PNC_docs` ADR-0006 (Guest pricing)](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0006-guest-pricing.md), [`ADR-0010 (Event contracts)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0010-event-contracts-and-topic-conventions.md), [`ADR-0011 (Delivery guarantees and sagas)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), [`ADR-0012 (Runtime and frameworks)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0012-runtime-and-frameworks.md), [`ADR-0013 (Personal data on the log)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0013-personal-data-on-the-log.md), [`ADR-0021 (Zero-Python guardrail)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0021-zero-python-enterprise-stack-guardrail.md).

```mermaid
flowchart LR
    UP["EV PnC callers (ocpi-emsp / planner)"] -->|"X-Tenant-Id + Idempotency-Key + traceparent"| API["ContractWalletController (/v1)"]
    API --> SAGA["ContractWalletSagaService (EV-19 / EV-08)"]
    SAGA -->|"PspGatewayPort ACL"| PSP["StubPspGatewayAdapter / Masterpass (TR-18 HSM)"]
    SAGA -->|"CloudEvents outbox (ce_id, ce_type, traceparent, mandateid)"| OUTBOX["ev.payment.wallet-state-changed.v1 & ev.payment.payment-state-changed.v1"]
    OUTBOX -->|"on capture failure: release + dunningRequired=true"| COMP["COMPENSATED_RELEASED"]
```

### 4.1 Business (owner: business-architect)

- **Current state:** Implements `EV-19` (consented contract wallet registration, per-transaction and UTC daily spend caps, immediate revocation, expiry fail-closed checks) and `EV-08` (pre-auth, bounded CDR capture, explicit release compensation on PSP capture failure with dunning flag, and semantic refund) inside the bounded EV PnC family (`EV-J2`).
- **Target vision:** Full payment orchestration product covering guest-session ad-hoc payments (`EV-07` / `ADR-0006`), durable settlement reconciliation against live PSPs, and documented customer/operator journeys at target business-depth rating `5`.
- **Gaps:** No full domain brief, personas/journeys, KPI dictionary, or guest-pricing runtime flow (`EV-07`) yet; full payments depth pass is queued directly after loyalty (`~/grok-handover/business-depth-map.md`, `PAY-16`, `PAY-02`).

### 4.2 Data (owner: data-architect)

- **Current state:** Uses tenant-partitioned in-memory stores for `ContractWallet`, `PaymentHoldRecord`, 24-hour `Idempotency-Key` replay entries, and `OutboxEventRecord` carrying strict pseudonymous identifiers (`driverRef`, `vehicleRef`, `emaid`, `contractId`, `walletId`, `mandateId`, `paymentId`; zero PAN, VIN, TCKN, or PII per `ADR-0013`) plus CloudEvents headers (`ce_id`, `ce_specversion`, `ce_type`, `ce_source`, `ce_time`, `ce_subject`, `traceparent`, `correlationid`, `mandateid`, `dataclass`, `tenant_id`).
- **Target vision:** Durable ACID PostgreSQL storage with transactional outbox table, `(tenant_id, consumer, ce_id)` idempotency table (`ADR-0011`), and Strimzi KRaft Apache Kafka 4.x publishers on `ev.payment.wallet-state-changed.v1` and `ev.payment.payment-state-changed.v1` (zero Redis Pub/Sub on state or money paths).
- **Gaps:** PostgreSQL Flyway migrations, Spring Modulith / Debezium outbox relay (`ADR-0011`), Avro serialization bindings (`EV_PNC_ocpi-model`), and statutory financial archival policies remain open (`TODO.md`, `PAY-02`).

### 4.3 Application (owner: application-architect)

- **Current state:** Contract-first REST API ([`openapi/contract-wallet-v1.yaml`](openapi/contract-wallet-v1.yaml)) and event specification ([`asyncapi/payment-events-v1.yaml`](asyncapi/payment-events-v1.yaml)) backed by `ContractWalletController`, RFC 9457 `GlobalExceptionHandler` (`application/problem+json`), `ContractWalletSagaService`, injected `Clock`, and `PspGatewayPort` (`StubPspGatewayAdapter`), plus existing `PaymentSagaService` compatibility and Actuator health/readiness probes.
- **Target vision:** API-first payment boundary registered automatically in `COPUR/Api-Souq-Plus`, Masterpass/PSP sandbox HTTP adapter behind `PspGatewayPort` (`PAY-02`), and live `ev.roaming.cdr-received.v1` Kafka consumer with non-blocking retries and DLT (`ADR-0011`).
- **Gaps:** Live HTTP adapter for `PspGatewayPort` (`PAY-02`), live `ev.roaming.cdr-received.v1` Kafka consumer (`TODO.md`), `EV_PNC_ocpi-emsp` HTTP client wiring, and ASP GitHub App automated shard sync (`PLT-76`) remain open.

### 4.4 Technology (owner: technology-architect; cicd-devsecops for the pipeline)

- **Current state:** Built with Java `26` toolchain (`options.release = 25` aligned with `Dockerfile` `eclipse-temurin:25-jre-alpine`, `-Xlint:all -Werror`), Spring Boot `4.1.2`, Spring Dependency Management `1.1.7`, Gradle `9.8.2`, Checkstyle `10.26.1` (`maxErrors = 0`, `maxWarnings = 0`), JaCoCo `0.8.16` (`>= 85%` LINE coverage gate), virtual threads enabled (`spring.threads.virtual.enabled=true`), zero Kotlin (`ADR-0012`), zero Python (`ADR-0021`), non-root container (`USER 10001`), and SHA-pinned GitHub Actions (`ci.yml`, `auditor.yml`, `review.yml`).
- **Target vision:** Production-hardened PostgreSQL + Strimzi KRaft Kafka deployment (`ADR-0023`), HSM/KMS-isolated PSP credentials (`TR-18`), OpenTelemetry OTLP trace export, and `PLT-71`/`PLT-76` CI manifest drift gate.
- **Gaps:** Live PostgreSQL/Kafka Testcontainers integration, HSM credential integration (`TR-18`), OpenTelemetry SDK exporter, and ASP CI drift workflow (`PLT-71`) remain open.

## 5. Domain position, rules, KPIs and compliance

- **Domain position:** `Payments` / `Payments orchestration` / `Consented contract wallet & payment saga` (core domain, target depth `5` — see `DOM-5` and `~/grok-handover/business-architecture-mandate.md`). Neighbours: `EV_PNC_ocpi-emsp`, `EV_PnC_Consent_decision`, & `EV_PNC_planner` (upstream callers inside the bounded EV PnC family, Customer-Supplier), `EV_PNC_invoicing` & `EV_PNC_loyalty` (downstream consumers of `ev.payment.payment-state-changed.v1` per `ADR-0011`, Published Language), external PSP / Masterpass (`Anticorruption Layer` behind `PspGatewayPort`, open on `PAY-02` / `TR-18`).
- **Key business rules:**
  1. `ConsentAndMandateFailClosed` (`EV-19` / `RC-GATE-003`): Pre-authorization fails closed (`403`) if the wallet is `REVOKED`, mandate-expired (`expiresAt <= now`), or `mandateId` mismatches.
  2. `PerTxAndUtcDailySpendCaps` (`EV-19` / `EV-J2`): Pre-authorization enforces `preAuthMinor <= perTxCapMinor` and `dailySpentUtc + preAuthMinor <= dailyCapMinor` (`422`); captures and releases free unused reserved capacity immediately.
  3. `IdempotentCommandsWithConflictDetection` (`ADR-0011` / `EV-J2`): Every mutating POST command requires `Idempotency-Key` (24-hour replay window returning identical outcomes; payload mismatch returns `409`).
  4. `CaptureBoundedAndCompensatedOnPspFailure` (`EV-08` / `ADR-0011`): CDR capture enforces `0 <= finalCdrMinor <= preAuthMinor`; if PSP capture fails, the saga releases the pre-auth hold via `PspGatewayPort.release`, sets `COMPENSATED_RELEASED`, and emits `PaymentCaptureCompensated` (`dunningRequired = true`) via outbox.
  5. `CloudEventsOutboxNoPubSub` (`ADR-0010` / `ADR-0011`): Every wallet and payment state change records a pseudonymous CloudEvents outbox record (`ce_id`, `ce_type`, `traceparent`, `mandateid`, `tenant_id`) with zero Redis Pub/Sub on state or money paths.
- **KPIs:** open — see `DOM-5` and post-loyalty depth pass (planned operational SLOs: synchronous wallet read `p95 < 300 ms`, revocation latency `< 5 s`, outbox publish lag `p99 <= 2 s`, zero uncompensated capture leaks).
- **Regulatory notes:** External PSP / Masterpass integration requires PCI-DSS tokenization and HSM credential isolation (`TR-18`, open on `PAY-02`). Per `ADR-0013`, `EV_PNC_payments` carries pseudonymous `driverRef`, `vehicleRef`, `emaid`, and `mandateId` only and must never log or persist raw card PAN, VIN, TCKN, or PII.
  - **Open counsel / compliance questions (not invented):** PCI-DSS SAQ scope vs tokenization vendor boundary (`TR-18` / `SEC`), BKM/TCMB e-money or payment facilitator licensing boundary (`PAY-02`), statutory chargeback/refund retention period, and VAT/guest-pricing split reconciliation (`ADR-0006` / `INV`) require Counsel/Security/Tax Adviser sign-off before production launch.
- **Requirements:** [`BACKLOG.md`](BACKLOG.md) (`PAY-01`, `PAY-02`), [`TODO.md`](TODO.md), Kaneo `PAY-18`, `PAY-16`, `DOM-5`, `PRD-14`, [`ADR-0006`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0006-guest-pricing.md), [`ADR-0010`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0010-event-contracts-and-topic-conventions.md), [`ADR-0011`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), programme baseline `RC-01`, `EV-19`, `EV-08`, `EV-J2`.
- **Business-depth rating:** `3` (contracts + consented wallet & compensation saga implemented; target `5`; full payments depth pass queued after loyalty) — last reviewed `2026-12-05 Europe/Istanbul` by `Payments squad agent` (pending `business-architect` and layer-owner reviews on `PAY-18`). Next pass due on `PAY-02` / post-loyalty depth pass.

---

## Ownership & Tech Stack

- **Owning squad:** `PAY Payments` squad (Kaneo board `PAY`, MCP port `7107`).
- **Runtime:** Java `26` toolchain (`release 25`), Spring Boot `4.1.2`, Gradle `9.8.2`, Checkstyle `10.26.1`, JaCoCo `0.8.16` (`>= 85%`), virtual threads enabled (`spring.threads.virtual.enabled=true`), zero Kotlin (`ADR-0012`), Apache-2.0 licensed.

## Run and Verification

```bash
./gradlew bootRun --no-daemon      # starts the service on http://localhost:8080
./gradlew clean check --no-daemon  # runs Checkstyle, JUnit 5 suite, and JaCoCo >=85% gate
gitleaks detect --source . --no-git
```

## License

Apache-2.0
