# EV_PNC_payments

Payment orchestration saga and PSP/Masterpass anti-corruption layer (`X-12` Wave 2 commercial repository) for EV Plug&Charge and roaming charging sessions.

## 1. Point of View and value pitch

- **Point of view:** Owned by the `PAY Payments` squad for upstream roaming/session callers (`EV_PNC_ocpi-emsp`, `EV_PNC_planner`) and downstream settlement (`EV_PNC_invoicing`); isolates external PSP and Masterpass protocols behind a strict anti-corruption layer with deterministic `paymentId` idempotency.
- **Business value:** Prevents double-charging, uncaptured sessions, and revenue leakage across pre-authorization, CDR-based final capture, and semantic refunds by guaranteeing single-capture-per-`paymentId` execution and auditable payment state transitions.
- **Product value:** Provides an orchestrated payment saga (`AUTHORIZED -> CAPTURED -> REFUNDED`) that lets upstream charging flows reserve funds prior to a session, capture the exact final CDR amount without over-capture, and emit canonical `ev.payment.payment-state-changed.v1` outbox events for invoicing.

## 2. Exposed services and contracts

> **Automation notice:** Generated CI synchronization and manifest drift validation wait on the `PLT-76` two-repo pilot (`PLT-71` / `PLT-75`). The table below reflects the current Wave 2 skeleton on `main`.

| Service | Interface (REST / event / MCP) | Version | Exposure (public / partner / internal) | Spec (Swagger / OpenAPI / AsyncAPI / MCP) | ASP catalog |
|---|---|---|---|---|---|
| `ev-pnc-payments` (Actuator health & probes) | REST | `0.1.0` | internal | open — Spring Boot Actuator probes only ([`application.yml`](src/main/resources/application.yml)); payment REST OpenAPI contract pending `PAY-02` | open — pending `PLT-76`; inventory tracked in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |
| `ev.payment.payment-state-changed.v1` | event | `v1` | internal | open — emitted via [`PaymentSagaService`](src/main/java/com/evpnc/payments/PaymentSagaService.java) in-memory outbox; AsyncAPI/Avro contract pending `EV_PNC_ocpi-model` & `PLT-70` | open — pending `PLT-76`; inventory tracked in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |

## 3. ASP registration (Api-Souq-Plus)

- **Manifest:** open — see `PLT-70` (manifest filename `api-manifest.yaml` vs `.api-manifest.yaml` and Draft 2020-12 schema pending ADR acceptance).
- **Last registered:** static placeholder — `![ASP](https://img.shields.io/badge/ASP-pending--PLT--76-lightgrey)` `0.1.0` at `1194bd0` (static inventory tracked in `COPUR/Api-Souq-Plus` `catalog/products/ev-pnc-platform.json`; automated badge/version updates activate after `PLT-76`).
- **How it stays current:** on every push to `main` and on every **release tag**, a GitHub App scoped to the `COPUR/Api-Souq-Plus` registry repo (no cross-repo write PATs) will open or update an idempotent per-service shard PR under `sources/<owner>/<repo>/` (OpenAPI 3.x stored as 3.1; Swagger 2.0 converted to 3.1) and update the README badge and last-registered version/SHA in that registry or release PR.

## 4. Architecture Vision (BDAT)

- **Vision last reviewed:** `2026-12-04 Europe/Istanbul` — Business: pending `business-architect` review; Data: pending `data-architect` review; Application: pending `application-architect` review; Technology: pending `technology-architect` and `cicd-devsecops` review. Next review due on `PAY-02` / post-loyalty payments depth pass.
- **ADRs and diagrams:** [`EV_PNC_docs` ADR-0006 (Guest pricing)](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0006-guest-pricing.md), [`ADR-0010 (Event contracts)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0010-event-contracts-and-topic-conventions.md), [`ADR-0011 (Delivery guarantees and sagas)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), [`ADR-0012 (Runtime and frameworks)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0012-runtime-and-frameworks.md), [`ADR-0013 (Personal data on the log)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0013-personal-data-on-the-log.md), [`ADR-0021 (Zero-Python guardrail)`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0021-zero-python-enterprise-stack-guardrail.md).

```mermaid
flowchart LR
    UP["Upstream callers (ocpi-emsp / planner)"] -->|"authorize / CDR capture / refund"| SAGA["PaymentSagaService (EV_PNC_payments)"]
    SAGA -->|"idempotent PSP ACL (planned PAY-02)"| PSP["Masterpass / External PSP (TR-18 HSM)"]
    SAGA -->|"ev.payment.payment-state-changed.v1 (outbox)"| INV["EV_PNC_invoicing (downstream consumer)"]
```

### 4.1 Business (owner: business-architect)

- **Current state:** Supports the Wave 2 core state machine (`AUTHORIZED -> CAPTURED -> REFUNDED`) in [`PaymentSagaService`](src/main/java/com/evpnc/payments/PaymentSagaService.java) with `paymentId` idempotency, bounded capture (`0 <= finalCdrMinor <= preAuthMinor`), and semantic refund rules aligned with `ADR-0011` and `DOM-5`.
- **Target vision:** Full payment orchestration product covering guest-session pre-authorization (`ADR-0006`), CDR-triggered final settlement, automated semantic refund/compensation flows, reconciliation against external PSPs, and documented customer/operator journeys with a target business-depth rating of `5`.
- **Gaps:** No domain brief, personas/journeys, KPI dictionary, or guest-pricing ownership split yet; full payments depth pass is queued directly after loyalty (`~/grok-handover/business-depth-map.md`, `PAY-16`, `PAY-02`).

### 4.2 Data (owner: data-architect)

- **Current state:** Uses in-memory `ConcurrentHashMap<String, PaymentRecord>` and `CopyOnWriteArrayList<OutboxEvent>` holding only `paymentId`, pseudonymous `driverRef`, `minorAmount`, `currency`, `state`, and `updatedAt` (no card PAN or raw personal data per `ADR-0013`).
- **Target vision:** Durable ACID PostgreSQL storage with a transactional outbox table and `(consumer, ce_id)` idempotency table per `ADR-0011`, producing CloudEvents-enveloped `ev.payment.payment-state-changed.v1` events keyed by `paymentId` and consuming `ev.roaming.cdr-received.v1`.
- **Gaps:** Persistent PostgreSQL schema/Flyway migrations, transactional outbox relay (`Spring Modulith` or Debezium per `ADR-0011`), Avro/AsyncAPI event contracts, and retention/archival policies are not yet implemented (`TODO.md`, `PAY-02`).

### 4.3 Application (owner: application-architect)

- **Current state:** Minimal Spring Boot application (`PaymentsApplication`, `PaymentSagaService`) exposing Actuator health/readiness probes and unit-tested domain transitions (`PaymentSagaServiceTest`), with no public REST controllers or external HTTP/Kafka adapters yet.
- **Target vision:** API-first payment orchestration boundary publishing OpenAPI 3.1 + AsyncAPI/Avro contracts registered in `COPUR/Api-Souq-Plus`, a strict PSP/Masterpass anti-corruption layer (`PAY-02`), and a live `ev.roaming.cdr-received.v1` Kafka consumer with non-blocking retries and DLT (`ADR-0011`).
- **Gaps:** REST/event API contracts (`OpenAPI 3.1` / `AsyncAPI 3.0`), `ev.roaming.cdr-received.v1` consumer (`TODO.md`), Masterpass/PSP HTTP adapter (`PAY-02`), and ASP manifest (`PLT-70`) are open.

### 4.4 Technology (owner: technology-architect; cicd-devsecops for the pipeline)

- **Current state:** Compiled with Java `26` toolchain (`build.gradle`), Spring Boot `4.1.2`, Spring Dependency Management `1.1.7`, Gradle `9.8.2`, virtual threads enabled (`spring.threads.virtual.enabled=true`), zero Kotlin (`ADR-0012`), zero Python (`ADR-0021`), non-root container (`USER 10001` in `Dockerfile`), and SHA-pinned GitHub Actions (`ci.yml` running `./gradlew clean check --no-daemon`, `auditor.yml` running `gitleaks` + repository audit + `ci-approver`, `review.yml` running Gemini CI reviewer).
- **Target vision:** Production-hardened container image aligned to Java `26`, PostgreSQL + Strimzi KRaft Kafka integration (`ADR-0023`), HSM/KMS-isolated PSP credentials (`TR-18`), OpenTelemetry W3C `traceparent` propagation, and `PLT-71`/`PLT-76` CI manifest validation.
- **Gaps:** `Dockerfile` base image currently pins `eclipse-temurin:25-jre-alpine` while `build.gradle` targets Java `26` toolchain; Checkstyle/JaCoCo gates, live Kafka/PostgreSQL testcontainers, HSM integration (`TR-18`), and ASP manifest CI checks (`PLT-71`) remain open.

## 5. Domain position, rules, KPIs and compliance

- **Domain position:** `Payments` / `Payments orchestration` / `Payment saga & PSP ACL` (core domain, target depth `5` — see `DOM-5` and `~/grok-handover/business-architecture-mandate.md`). Neighbours: `EV_PNC_ocpi-emsp` & `EV_PNC_planner` (upstream session/CDR triggers via planned `ev.roaming.cdr-received.v1`, Customer-Supplier), `EV_PNC_invoicing` (downstream consumer of `ev.payment.payment-state-changed.v1` per `ADR-0011`, Published Language), external PSP / Masterpass (`Anticorruption Layer`, open on `PAY-02` / `TR-18`).
- **Key business rules:**
  1. `PaymentIdempotency` (`PAY-01` / `ADR-0011`): `paymentId` serves as the PSP idempotency key; repeated `authorize` or `captureFromCdr` calls for the same `paymentId` replay safely without duplicate state changes or outbox events.
  2. `LinearSagaTransitions` (`ADR-0011`): payment states follow `AUTHORIZED -> CAPTURED -> REFUNDED`; only `CAPTURED` payments can be refunded.
  3. `CaptureBoundedByPreAuth`: final CDR capture enforces `0 <= finalCdrMinor <= preAuthMinor`; amounts exceeding pre-authorization fail closed (`IllegalArgumentException`).
  4. `PositivePreAuthInput`: `authorize` rejects blank `paymentId` or `preAuthMinor <= 0`.
  5. `OutboxAtomicityIntent` (`ADR-0011`): state mutations record `ev.payment.payment-state-changed.v1` in the service outbox keyed by `paymentId` (live Kafka relay pending `TODO.md`).
- **KPIs:** open — see `DOM-5` and post-loyalty depth pass (planned operational SLOs: outbox publish lag `p99 <= 2 s` per `ADR-0011`, zero duplicate PSP captures per `paymentId`, pre-auth/capture reconciliation rate).
- **Regulatory notes:** External PSP / Masterpass integration requires PCI-DSS tokenization and HSM credential isolation (`TR-18`, open on `PAY-02`). Per `ADR-0013`, `PaymentSagaService` and `ev.payment.payment-state-changed.v1` carry pseudonymous `driverRef` only and must never log or persist raw card PAN or personal data.
  - **Open counsel / compliance questions (not invented):** PCI-DSS SAQ scope vs tokenization vendor boundary (`TR-18` / `SEC`), BKM/TCMB e-money or payment facilitator licensing boundary (`PAY-02`), statutory chargeback/refund retention period, and VAT/guest-pricing split reconciliation (`ADR-0006` / `INV`) require Counsel/Security/Tax Adviser sign-off before production launch.
- **Requirements:** [`BACKLOG.md`](BACKLOG.md) (`PAY-01`, `PAY-02`), [`TODO.md`](TODO.md), Kaneo `PAY-16`, `DOM-5`, `PRD-14`, [`ADR-0006`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0006-guest-pricing.md), [`ADR-0011`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), programme baseline `RC-01`.
- **Business-depth rating:** `2` (Wave 2 skeleton; target `5`; full payments depth pass queued after loyalty) — last reviewed `2026-12-04 Europe/Istanbul` by `Payments squad agent` (pending `business-architect` and BDAT layer-owner reviews on `PAY-16`). Next pass due on `PAY-02` / post-loyalty depth pass.

---

## Ownership & Tech Stack

- **Owning squad:** `PAY Payments` squad (Kaneo board `PAY`, MCP port `7107`).
- **Runtime:** Java `26`, Spring Boot `4.1.2`, Gradle `9.8.2`, virtual threads enabled (`spring.threads.virtual.enabled=true`), zero Kotlin (`ADR-0012`), Apache-2.0 licensed.

## Run and Verification

```bash
./gradlew bootRun --no-daemon      # starts the service on http://localhost:8080
./gradlew clean check --no-daemon  # runs compilation and JUnit 5 unit tests
gitleaks detect --source . --no-git
```

## License

Apache-2.0
