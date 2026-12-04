# EV_PNC_payments

Payment orchestration saga and PSP/Masterpass anti-corruption layer (`X-12` Wave 2 commercial repository) for EV Plug&Charge and roaming charging sessions.

## 1. Point of View and value pitch

- **Point of view:** Owned by the `PAY Payments` squad for upstream roaming/session callers (`ocpi-emsp`, `planner`) and downstream settlement (`invoicing`); keeps PSP-specific protocols behind a strict anti-corruption layer with deterministic `paymentId` idempotency.
- **Business value:** Prevents double-charging and revenue leakage across pre-authorization, CDR-based final capture, and semantic refunds by guaranteeing single-capture-per-`paymentId` execution and auditable payment state transitions.
- **Product value:** Exposes an orchestrated payment saga (`AUTHORIZED -> CAPTURED -> REFUNDED`) that lets upstream charging services reserve funds before a session, settle the exact final CDR amount without over-capture, and emit canonical `ev.payment.payment-state-changed.v1` outbox events for invoicing.

## 2. Exposed services and contracts

> **Automation notice:** Shared manifest-to-README table validation (`PLT-71`) and ASP pilot registration (`PLT-76`) are still pending; the table below reflects the current Wave 2 skeleton on `main` (`PaymentSagaService` and Spring Boot Actuator probes).

| Service | Interface (REST / event / MCP) | Version | Exposure (public / partner / internal) | Spec (Swagger / OpenAPI / AsyncAPI / MCP) | ASP catalog |
|---|---|---|---|---|---|
| `ev-pnc-payments` (Actuator health & probes) | REST | `0.1.0` | internal | open — Spring Boot Actuator probes only (`src/main/resources/application.yml`); REST payment API OpenAPI contract pending `PAY-02` | open — pending `PLT-76`; inventory in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |
| `ev.payment.payment-state-changed.v1` | event | `v1` | internal | open — emitted via `PaymentSagaService` in-memory outbox; AsyncAPI/Avro contract pending `EV_PNC_ocpi-model` & `PLT-70` | open — pending `PLT-76`; inventory in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`) |

## 3. ASP registration (Api-Souq-Plus)

- **Manifest:** open — see `PLT-70` (manifest filename `api-manifest.yaml` vs `.api-manifest.yaml` and Draft 2020-12 schema pending ADR acceptance).
- **Last registered:** static placeholder — automated ASP registration not yet active (`PLT-71` / `PLT-76` pilot pending); repository inventory entry tracked in `COPUR/Api-Souq-Plus` (`catalog/products/ev-pnc-platform.json`, scan @ `1194bd0`).
- **How it stays current:** on every push to `main` and on every **release tag**, a GitHub App scoped to the `COPUR/Api-Souq-Plus` registry repo (no cross-repo write PATs) opens or updates an idempotent per-service shard PR under `sources/<owner>/<repo>/` (OpenAPI 3.x stored as 3.1; Swagger 2.0 converted to 3.1) and updates the README badge and last-registered version/SHA in that registry or release PR.

## 4. Domain position, rules, KPIs and compliance

- **Domain position:** `Payments` / `Payments orchestration` / `Payment saga & PSP ACL` (`supporting` subdomain proposal — see Kaneo `DOM-5`). Neighbours: `EV_PNC_ocpi-emsp` & `EV_PNC_planner` (upstream CDR/session triggers via planned `ev.roaming.cdr-received.v1`), `EV_PNC_invoicing` (downstream consumer of `ev.payment.payment-state-changed.v1` per `ADR-0011`), external PSP / Masterpass (`Anticorruption Layer`, open on `PAY-02` / `TR-18`).
- **Key business rules:**
  1. `PaymentIdempotency` (`PAY-01` / `ADR-0011`): `paymentId` acts as the PSP idempotency key; repeated `authorize` or `captureFromCdr` calls for the same `paymentId` replay safely without duplicate state changes or outbox events.
  2. `LinearSagaTransitions` (`ADR-0011`): payment states follow `AUTHORIZED -> CAPTURED -> REFUNDED`; only `CAPTURED` payments can be refunded.
  3. `CaptureBoundedByPreAuth`: final CDR capture requires `0 <= finalCdrMinor <= preAuthMinor`; amounts exceeding pre-authorization fail closed (`IllegalArgumentException`).
  4. `PositivePreAuthInput`: `authorize` rejects blank `paymentId` or `preAuthMinor <= 0`.
  5. `OutboxAtomicityIntent` (`ADR-0011`): state mutations record `ev.payment.payment-state-changed.v1` in the service outbox keyed by `paymentId` (live Kafka relay pending `TODO.md`).
- **KPIs:** open — see `DOM-5` and tribe KPI dictionary (planned operational targets: outbox publish lag p99 <= 2 s per `ADR-0011`, zero duplicate PSP captures per `paymentId`, authorization/capture reconciliation rate).
- **Regulatory notes:** PSP / Masterpass integration requires PCI-DSS tokenization and HSM partition (`TR-18`, open on `PAY-02`); per `ADR-0013`, `PaymentSagaService` and `ev.payment.payment-state-changed.v1` handle pseudonymous `driverRef` only and store no raw card PAN or personal data. Full compliance matrix: open — see `SEC` board / `PAY-02`.
- **Requirements:** [`BACKLOG.md`](BACKLOG.md) (`PAY-01`, `PAY-02`), [`TODO.md`](TODO.md), Kaneo `PAY-16`, `DOM-5`, `PRD-14`, [`EV_PNC_docs` ADR-0011](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md).
- **Business-depth rating:** `2` (Wave 2 skeleton; full payments depth pass queued after loyalty) — last reviewed `2026-12-04 Europe/Istanbul` by `Payments squad agent` (pending `business-architect` review on `PAY-16`). Next pass due on `PAY-02` / post-loyalty depth pass.

---

## Tech stack & implementation status

- **Runtime:** Java 26 + Spring Boot `4.1.2`, Gradle `9.8.2`, virtual threads enabled (`spring.threads.virtual.enabled=true`), zero Kotlin per `ADR-0012 rev 0.4`.
- **Ownership:** `PAY Payments` squad (Kaneo board `PAY`, MCP port `7107`).
- **Scope on `main`:** `PaymentSagaService` (`AUTHORIZED -> CAPTURED -> REFUNDED`), `paymentId` idempotency, in-memory `ev.payment.payment-state-changed.v1` outbox, and Actuator liveness/readiness probes. Live `ev.roaming.cdr-received.v1` consumer and Masterpass/HSM adapter remain open (`TODO.md`, `PAY-02`).

## Run and verification

```bash
./gradlew bootRun --no-daemon      # starts the service on http://localhost:8080
./gradlew clean check --no-daemon  # runs compilation and JUnit 5 unit tests
```

## License

Apache-2.0
