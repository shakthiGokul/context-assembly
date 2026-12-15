# context-assembly

A small Python service that answers one business question: **which order just became ready for pickup, at which store, and when?**

It pulls new order status changes from Databricks on a schedule, assembles the context using the approved ontology, and publishes one `OrderReadyForPickup` signal per status change to Kafka. Signals are defined in a registry, so more signals can be added later without new code paths.

"Just" means within one poll interval plus a short settling delay (for example 60 s + 30 s). This is a scheduled pull, not a near-real-time trigger.

> **Status:** scaffold. The files under `src/context_assembly/`, the registry YAML, `docker-compose.yml`, `docs/adding-a-signal.md` and `tests/fixtures/ontology_snapshot.json` exist but are still empty. This README describes the intended design. Items marked **(planned)** do not exist yet.

## Who uses the signal

| Consumer | What it does |
|---|---|
| Notification app | Alerts the customer that the order is ready. It looks up the customer by `order_id`; the signal carries no customer personal data. |
| Store dashboard | Updates the store's pickup queue. |

Both consumers must skip any `signal_id` they have already processed.

## Scope

| Area | What |
|---|---|
| **Owned by this repo** | Signal registry, context assembly, Kafka publication, scheduling, checkpointing, logs and metrics |
| **Upstream** (not in this repo) | Event data source → Kafka topic → integration layer → Databricks tables; EIMP/CP3 feeding the AI-generated ontology |
| **Downstream** (not in this repo) | Notification app, store dashboard |
| **External infrastructure** | The Kafka broker |

**The ontology is created, approved and versioned in Databricks (Unity Catalog).** This repo never defines the ontology; it only reads the approved version through `databricks_reader.py`.

## Architecture

Color legend:

- 🩶 Gray: external dependencies (ingestion, Databricks tables, approved AI-generated ontology, Kafka broker, consuming apps)
- 🟣 Purple: signal registry (YAML definitions, Pydantic validation)
- 🔵 Blue: context assembly (Python worker, SQL builder, Databricks reader, rule evaluator, payload assembler)
- 🟠 Orange: publication (confluent-kafka producer, delivery handling). The Kafka broker itself is external infrastructure, drawn gray with a dashed orange border.
- 🟢 Green: operational support (scheduler, durable checkpoint, logs and metrics)

Diagram source: [docs/architecture.mmd](docs/architecture.mmd).

```mermaid
flowchart TB
    subgraph UP["🩶 Upstream dependencies · out of scope"]
        SRC["Event data source"]:::ext
        ING["Ingestion<br/>Kafka topic → integration layer"]:::ext
        EIMP["EIMP / CP3"]:::ext
        subgraph DBX["Databricks · Unity Catalog"]
            ONT["Approved AI-generated ontology<br/>versioned"]:::ext
            T_HIST[("order_status_history")]:::ext
            T_ORD[("orders")]:::ext
            T_STORE[("stores")]:::ext
        end
    end

    subgraph SCOPE["Signal scope · context-assembly service · Python"]
        subgraph REG["🟣 Signal registry"]
            YAML["Signal definitions<br/>YAML in Git"]:::reg
            PYD["Pydantic validation<br/>+ ontology cross-check"]:::reg
        end
        subgraph SCHEDG["🟢 Scheduling"]
            SCHED["Scheduler<br/>configurable poll interval"]:::ops
        end
        subgraph ASM["🔵 Context assembly"]
            WORKER["Python worker<br/>one poll tick"]:::asm
            QBUILD["SQL builder<br/>LEFT JOINs from ontology paths"]:::asm
            DBCLIENT["Databricks reader<br/>SQL Connector · tables + ontology"]:::asm
            RULE["Eligibility rule evaluator<br/>to_status = READY_FOR_PICKUP"]:::asm
            PAYLOAD["Payload assembler<br/>Pydantic validation · parks missing context"]:::asm
        end
        subgraph PUB["🟠 Publication"]
            PRODUCER["confluent-kafka producer<br/>idempotent · acks=all · key = order_id"]:::pub
            DELIVERY["Delivery handler<br/>acks · retries · backoff"]:::pub
        end
        subgraph STATE["🟢 State and observability"]
            CKPT[("Durable checkpoint<br/>cursor · published ledger · parked records")]:::ops
            OBS["JSON logs + Prometheus metrics"]:::ops
        end
    end

    subgraph INFRA["🩶 External infrastructure"]
        KAFKA[["Kafka broker<br/>signals.order-ready-for-pickup.v1<br/>+ dead-letter topic"]]:::kafka
    end

    subgraph DOWN["🩶 Downstream consumers · out of scope"]
        NOTIFY["Notification app<br/>alerts the customer"]:::ext
        DASH["Store dashboard<br/>updates pickup queue"]:::ext
    end

    subgraph LEGEND["Legend"]
        direction LR
        LG1["🩶 External dependency"]:::ext
        LG2["🟣 Signal registry"]:::reg
        LG3["🔵 Context assembly"]:::asm
        LG4["🟠 Publication"]:::pub
        LG5["🟢 Operational support"]:::ops
    end

    SRC -->|emit events| ING
    ING -->|land rows| T_HIST
    EIMP -->|feed enterprise model| ONT

    YAML -->|load definition| PYD
    ONT -->|read approved ontology via Databricks reader| PYD
    PYD -->|register validated signal| WORKER
    SCHED -->|scheduled pull · no NRT trigger| WORKER

    WORKER -->|load cursor| CKPT
    WORKER -->|resolve relationship paths| QBUILD
    QBUILD -->|run incremental SQL| DBCLIENT
    T_HIST -->|read transitions| DBCLIENT
    T_ORD -->|resolve order| DBCLIENT
    T_STORE -->|resolve store| DBCLIENT
    DBCLIENT -->|joined rows| RULE
    RULE -->|eligible transitions| PAYLOAD
    PAYLOAD -->|validated payload| PRODUCER
    PRODUCER -->|publish signal| KAFKA
    KAFKA -->|broker ack| DELIVERY
    DELIVERY -->|save checkpoint after all acks| CKPT
    DELIVERY -.->|emit logs and metrics| OBS
    KAFKA -->|consume signal| NOTIFY
    KAFKA -->|consume signal| DASH

    DASH ~~~ LEGEND

    classDef ext fill:#E5E7EB,stroke:#6B7280,color:#111827
    classDef reg fill:#EDE9FE,stroke:#7C3AED,color:#2E1065
    classDef asm fill:#DBEAFE,stroke:#2563EB,color:#0B1F4D
    classDef pub fill:#FFEDD5,stroke:#EA580C,color:#431407
    classDef ops fill:#DCFCE7,stroke:#16A34A,color:#052E16
    classDef kafka fill:#E5E7EB,stroke:#EA580C,stroke-width:2px,stroke-dasharray:6 3,color:#111827

    style UP fill:#F3F4F6,stroke:#6B7280
    style DBX fill:#F9FAFB,stroke:#6B7280,stroke-dasharray:4 2
    style SCOPE fill:#FFFFFF,stroke:#111827,stroke-width:2px
    style SCHEDG fill:#F0FDF4,stroke:#16A34A
    style REG fill:#F5F3FF,stroke:#7C3AED
    style ASM fill:#EFF6FF,stroke:#2563EB
    style PUB fill:#FFF7ED,stroke:#EA580C
    style STATE fill:#F0FDF4,stroke:#16A34A
    style INFRA fill:#F3F4F6,stroke:#6B7280
    style DOWN fill:#F3F4F6,stroke:#6B7280
    style LEGEND fill:#FFFFFF,stroke:#9CA3AF,stroke-dasharray:3 3
```

## How one poll cycle works

1. The scheduler starts a cycle every `POLL_INTERVAL_SECONDS` (fixed delay, cycles never overlap).
2. At startup the registry loads the YAML signal definitions, validates them with Pydantic, and checks them against the approved ontology version read from Databricks. The service stops if the version is not approved or a required relationship is missing.
3. The worker loads the cursor `(ingested_at, transition_id)` from the checkpoint store.
4. `query.py` builds one incremental SQL query from the ontology relationship paths: `order_status_history` LEFT JOIN `orders` LEFT JOIN `stores`.
5. `databricks_reader.py` runs it through the Databricks SQL Connector and returns joined rows in `(ingested_at, transition_id)` order.
6. `rules.py` keeps only transitions that match the eligibility rule.
7. `assembler.py` builds and validates the payload. Rows with missing context are parked for retry.
8. `publisher.py` publishes each signal to Kafka with key `order_id` and waits for every broker acknowledgement. Then the checkpoint is saved.

## Tech stack

| Layer | Technology | Responsibility | Why |
|---|---|---|---|
| 🩶 External | Databricks Unity Catalog + Delta tables + SQL warehouse | Source tables and the approved ontology (primary and foreign keys, version) | Data and ontology already live there |
| 🩶 External | Apache Kafka broker | Signal topic and dead-letter topic | Shared event backbone for consumers |
| 🟣 Registry | YAML in Git | Signal definitions | Reviewed and versioned like code |
| 🟣 Registry | Pydantic v2 | Validate definitions, cross-check against ontology | Fails fast with clear errors |
| 🔵 Assembly | Python 3.11+ | Worker and orchestration | Team language |
| 🔵 Assembly | databricks-sql-connector | `databricks_reader.py`: read tables and ontology | Lightweight, no Spark cluster or JVM; suits small incremental reads against a SQL warehouse |
| 🔵 Assembly | Databricks SQL | Incremental query with LEFT JOINs | Joins run in the warehouse; LEFT JOIN keeps rows with missing context visible instead of dropping them |
| 🔵 Assembly | Pydantic v2 | Payload validation and JSON Schema export | Same tool as the registry; schema for consumers |
| 🟠 Publication | confluent-kafka (librdkafka) | Idempotent producer, delivery reports, retries | Mature client; `acks=all` + idempotence |
| 🟢 Ops | Built-in fixed-delay scheduler | Poll interval | Simple, no overlapping runs; runs in a container or as a Databricks job |
| 🟢 Ops | SQLite (local) / Delta table or Postgres (shared env) | Cursor, published-signal ledger, parked records | Survives restarts |
| 🟢 Ops | JSON logging + prometheus-client | Logs and metrics | Standard, easy to scrape |
| 🟢 Ops | pydantic-settings | Configuration from environment variables | Typed config |
| 🟢 Ops | uv (`pyproject.toml`, `uv.lock`, `.python-version`) | Python version, virtual environment, dependencies | One tool; the lockfile gives the same installs on every machine |
| 🟢 Ops | Docker Compose (Kafka in KRaft mode) | Local Kafka broker | One command for the demo |
| Testing | pytest, fake Databricks reader, fake Kafka producer | Unit and scenario tests | No external services needed |
| Code quality | Ruff, mypy, pre-commit, commitizen | Lint, format, type check, commit messages | See [Code quality](#code-quality) |

**Why the SQL Connector and not PySpark:** the service is a small, long-running Python worker that reads a few new rows per cycle and holds a Kafka producer and a checkpoint. A SQL warehouse plus the connector does that without a Spark cluster. If volume grows to millions of rows per cycle, move the read to a Databricks job with PySpark or Delta Change Data Feed.

## Repository structure

```
context-assembly/
├── registry/signals/order_ready_for_pickup.v1.yaml  🟣 signal definition, names the ontology version
├── sample_data/                   Excel files for local dev (see Sample data below)
├── src/context_assembly/
│   ├── config.py             🟢 settings from env vars + .env.<APP_ENV>
│   ├── registry.py           🟣 load + validate definitions
│   ├── databricks_reader.py  🔵 reads tables + approved ontology
│   ├── query.py              🔵 builds incremental SQL with LEFT JOINs
│   ├── rules.py              🔵 eligibility rule
│   ├── assembler.py          🔵 payload, validation, missing context
│   ├── envelope.py           🟠 signal_id, versions, JSON message
│   ├── publisher.py          🟠 confluent-kafka producer, delivery reports
│   ├── checkpoint.py         🟢 cursor, published ledger, parked records
│   ├── scheduler.py          🟢 poll loop
│   ├── worker.py             one poll cycle end to end
│   └── cli.py                validate | run | run-once | trace
├── tests/
│   ├── fixtures/ontology_snapshot.json  test-only copy of the approved ontology
│   └── test_*.py             (planned)
├── docs/
│   ├── architecture.mmd
│   └── adding-a-signal.md
├── docker-compose.yml
├── pyproject.toml            dependencies + context-assembly entry point
├── uv.lock                   locked dependency versions (commit it)
├── .python-version           Python 3.12 for local dev
├── .pre-commit-config.yaml   git hooks: lint, format, type check, commit message
└── .env.example              every setting with its default; copy to .env.dev
```

`databricks_reader.py` exposes three methods: `read_ontology(version)`, `read_transitions(cursor, batch_size)` and `read_by_ids(transition_ids)` (for parked rows). It is the only file that talks to Databricks, so tests replace just this one class.

## Signal definition

`registry/signals/order_ready_for_pickup.v1.yaml`:

```yaml
signal: OrderReadyForPickup
definition_version: 1.0.0
enabled: true
ontology_version: 1.0.0
payload_schema_version: 1.0.0
source_entity: order_status_history
cursor:
  column: ingested_at
  tiebreaker: transition_id
required_relationships:          # names must match the relationships in the Databricks ontology
  - order_status_history.order   # -> orders
  - orders.pickup_store          # -> stores
eligibility_rule:
  all:
    - {field: to_status, op: eq, value: READY_FOR_PICKUP}
    - {field: from_status, op: ne, value: READY_FOR_PICKUP}
output_fields:
  order_id:        {from: order.order_id, type: string, required: true}
  pickup_store_id: {from: order.pickup_store.store_id, type: string, required: true}
  store_name:      {from: order.pickup_store.store_name, type: string, required: true}
  ready_at:        {from: changed_at, type: timestamp, required: true}
destination:
  topic: signals.order-ready-for-pickup.v1
  key: order.order_id
on_missing_context:
  action: park_and_retry
  retry_window_hours: 24
  then: dead_letter              # topic: signals.dead-letter.v1
```

Supported rule operators: `eq`, `ne`, `in`, `not_in`, `is_null`, `is_not_null`, combined with `all` / `any`. `ne` treats NULL as "not equal".

## Signal contract

Example for source row `TRN-000021`: ORD-1001 moves from PACKED to READY_FOR_PICKUP at 2026-12-11 04:05:12 UTC and is ingested at 04:06:00 UTC.

**Kafka key:** `ORD-1001`

**Kafka value (JSON):**

```json
{
  "signal_id": "3b7ec566-c48c-5e04-8290-ae81c029f7d9",
  "signal_type": "OrderReadyForPickup",
  "event_time": "2026-12-11T04:05:12Z",
  "versions": {
    "signal_definition": "1.0.0",
    "ontology": "1.0.0",
    "payload_schema": "1.0.0"
  },
  "source": {
    "table": "main.retail.order_status_history",
    "transition_id": "TRN-000021",
    "ingested_at": "2026-12-11T04:06:00Z"
  },
  "context": {
    "order_id": "ORD-1001",
    "pickup_store_id": "STR-101",
    "store_name": "Koramangala Pickup Point",
    "ready_at": "2026-12-11T04:05:12Z"
  }
}
```

**Kafka headers:** `signal_id`, `signal_type`, `content-type: application/json`, `assembled_at` (processing time). Processing time is kept out of the value so the same input always produces byte-identical JSON.

**Signal ID:** UUIDv5 with namespace `uuid5(NAMESPACE_URL, "urn:context-assembly:signals")` = `ac99396d-fd58-5818-95c2-89e7575cb217` and name `"<signal name>|<source table>|<transition_id>"`, here `"OrderReadyForPickup|order_status_history|TRN-000021"`. The definition version is deliberately not part of the ID: re-sending the same transition after a minor definition change is still the same business event.

## Key design decisions

- **Cursor:** `(ingested_at, transition_id)`, compared as a pair with `ORDER BY ingested_at, transition_id`.
  - *Equal timestamps:* the `transition_id` tie-break means rows sharing an `ingested_at` are never skipped, even when a batch ends between them.
  - *Late-arriving records:* the cursor follows when a row landed (`ingested_at`), not when the event happened (`changed_at`), so late rows are still read.
  - *In-flight writes:* each read only covers rows with `ingested_at <= now - SETTLE_SECONDS`.
  - *Restarts:* the cursor is stored durably and reloaded at startup.
- **Duplicate read vs new transition:** the same `transition_id` read again (for example an upstream re-delivery) gives the same `signal_id` and is skipped using the published-signal ledger. A genuinely new transition (an order becomes ready a second time) has a new `transition_id` and is published.
- **Missing context:** if the order or store cannot be resolved, the row is parked and retried every cycle for up to 24 hours, then sent to the dead-letter topic. The cursor still advances so other orders are not blocked.
- **Versions:** every message carries the signal definition version, the ontology version and the payload schema version, plus the source table, `transition_id` and `ingested_at`, so it can be traced back to its inputs.
- **Producer settings:** `enable.idempotence=true`, `acks=all`, retries inside `delivery.timeout.ms`, key = `order_id` so each order's signals stay in order on one partition.
- **When the checkpoint advances:** only after every message in the batch has a successful delivery report. If any delivery fails, the checkpoint is not saved and the batch is re-read next cycle with backoff.
- **Crash after Kafka acknowledges but before the checkpoint is saved:** on restart the same rows are re-read and the same messages (same key, same `signal_id`, identical JSON) are sent again.
- **Delivery guarantee:** at-least-once. Consumers get effectively-once behaviour by storing processed `signal_id`s and skipping repeats.
- **No customer data in the signal:** consumers look up the customer by `order_id`.

## Sample data and expected results

`sample_data/` holds a small demo data set. All timestamps are UTC.

| File | Rows | Contents |
|---|---|---|
| [stores.xlsx](sample_data/stores.xlsx) | 5 | Pickup stores STR-101 to STR-105 (STR-105 is inactive) |
| [customers.xlsx](sample_data/customers.xlsx) | 9 | Dummy customers (`example.com` emails, fake phone numbers). Used by the notification app, not by the signal |
| [orders.xlsx](sample_data/orders.xlsx) | 10 | Orders, linked to `customers` and to `stores` through `pickup_store_id` |
| [order_status_history.xlsx](sample_data/order_status_history.xlsx) | 42 | Status transitions, the signal's source table |
| [pickup_signal_sample_data_guide.xlsx](sample_data/pickup_signal_sample_data_guide.xlsx) | — | Not uploaded. Sheets: `how_to_use`, `data_dictionary`, `relationships`, `expected_signals`, `batch_2_inserts` |

**Loading into Databricks:**

1. Upload the four table files one at a time: **New > Add or upload data > Create or modify a table**. Use the same catalog and schema for all four (for example `main.retail`). Table name = file name.
2. In the upload preview, check the types: all `*_id` columns, `postal_code` and `phone` as STRING; every `*_at` column as TIMESTAMP; `is_active` and `notification_opt_in` as BOOLEAN; `order_total` as DECIMAL(10,2) or DOUBLE.
3. Blank cells are NULLs on purpose: `from_status` on each order's first transition, `pickup_store_id` on the home-delivery order, `reason_code` on most rows.
4. `order_status_history` contains one deliberate duplicate row (TRN-000024, later `ingested_at`) to simulate an upstream re-delivery. Do not de-duplicate it on upload.

The `data_dictionary` and `relationships` sheets can be used as input to the AI ontology prompt. The relationship names there (`order_status_history.order`, `orders.pickup_store`) are the ones the registry requires.

### Scenarios

| Scenario | Data | Expected Kafka output | Checkpoint |
|---|---|---|---|
| Qualifying | ORD-1001, TRN-000021 | 1 signal (payload in [Signal contract](#signal-contract)) | Advances past the row after ack |
| Non-qualifying | All non-READY rows | Nothing | Advances past them |
| Missing store | ORD-1003 → STR-106 not in `stores` | Nothing yet; row parked | Advances; published after batch 2 adds STR-106 |
| Duplicate read | TRN-000024 appears twice | Only one signal | Second copy skipped, cursor advances |
| Replay after publication | Crash after ack, before checkpoint save | Same message again (same key, `signal_id`, JSON) | Re-read from last saved cursor; consumers skip by `signal_id` |
| Ready twice | ORD-1005, TRN-000031 and TRN-000038 | 2 signals, different `signal_id` | Advances |
| Equal `ingested_at` | ORD-1006 / ORD-1007 at 05:30:00 | 2 signals | Tie-break on `transition_id` |
| Late arrival | ORD-1010, changed 04:15, ingested 06:45 | 1 signal | Caught because cursor uses `ingested_at` |

Totals: **7 signals and 1 parked** after the initial load; **9 signals and 0 parked** after running the batch-2 SQL (adds store STR-106, ORD-1004 becomes ready as TRN-000042, ORD-1001 picked up as TRN-000043).

### Expected signals

Kafka key = `order_id` in every case. Listed in cursor order.

| # | Run | `order_id` | `transition_id` | `pickup_store_id` | `store_name` | `ready_at` (UTC) |
|---|---|---|---|---|---|---|
| 1 | Initial load | ORD-1001 | TRN-000021 | STR-101 | Koramangala Pickup Point | 2026-12-11T04:05:12Z |
| 2 | Initial load | ORD-1002 | TRN-000024 | STR-102 | Andheri West Store | 2026-12-11T04:20:30Z |
| 3 | Initial load | ORD-1005 | TRN-000031 | STR-104 | Connaught Place Store | 2026-12-11T04:40:00Z |
| 4 | Initial load | ORD-1005 | TRN-000038 | STR-104 | Connaught Place Store | 2026-12-11T05:25:45Z |
| 5 | Initial load | ORD-1006 | TRN-000039 | STR-101 | Koramangala Pickup Point | 2026-12-11T05:28:40Z |
| 6 | Initial load | ORD-1007 | TRN-000040 | STR-102 | Andheri West Store | 2026-12-11T05:29:05Z |
| 7 | Initial load | ORD-1010 | TRN-000023 | STR-104 | Connaught Place Store | 2026-12-11T04:15:00Z |
| 8 | Batch 2 | ORD-1003 | TRN-000026 | STR-106 | Whitefield Pickup Point | 2026-12-11T04:30:00Z |
| 9 | Batch 2 | ORD-1004 | TRN-000042 | STR-103 | Salt Lake Sector V Store | 2026-12-11T07:10:00Z |

ORD-1010's customer has `notification_opt_in = FALSE`. The signal is still published; the notification app decides not to alert.

### Batch 2

Run the service once against the initial load. Then run this SQL (from the `batch_2_inserts` sheet; replace `main.retail` with your catalog and schema) and run the service again. Only the new rows are read.

```sql
-- 1. New store lands; releases the parked ORD-1003 signal
INSERT INTO main.retail.stores (store_id, store_name, address_line1, city, state, postal_code, country_code, timezone, pickup_hours, is_active, created_at, updated_at)
VALUES ('STR-106', 'Whitefield Pickup Point', 'ITPL Main Road, Whitefield', 'Bengaluru', 'Karnataka', '560066', 'IN', 'Asia/Kolkata', '09:00-21:00', true, current_timestamp(), current_timestamp());

-- 2. ORD-1004 becomes ready (new qualifying transition)
INSERT INTO main.retail.order_status_history (transition_id, order_id, from_status, to_status, changed_at, source_system, reason_code, ingested_at)
VALUES ('TRN-000042', 'ORD-1004', 'PACKED', 'READY_FOR_PICKUP', TIMESTAMP'2026-12-11 07:10:00', 'STORE_APP', NULL, current_timestamp());

-- 3. ORD-1001 is collected (non-qualifying)
INSERT INTO main.retail.order_status_history (transition_id, order_id, from_status, to_status, changed_at, source_system, reason_code, ingested_at)
VALUES ('TRN-000043', 'ORD-1001', 'READY_FOR_PICKUP', 'PICKED_UP', TIMESTAMP'2026-12-11 07:20:00', 'STORE_APP', NULL, current_timestamp());

-- 4. Optional: keep orders.current_status in step (the service does not read it)
UPDATE main.retail.orders SET current_status = CASE order_id WHEN 'ORD-1004' THEN 'READY_FOR_PICKUP' WHEN 'ORD-1001' THEN 'PICKED_UP' END,
  updated_at = CASE order_id WHEN 'ORD-1004' THEN TIMESTAMP'2026-12-11 07:10:00' WHEN 'ORD-1001' THEN TIMESTAMP'2026-12-11 07:20:00' END
WHERE order_id IN ('ORD-1004', 'ORD-1001');
```

## Prerequisites

- Databricks workspace with Unity Catalog; a catalog and schema (for example `main.retail`) where you can create tables
- SQL warehouse: server hostname and HTTP path
- Credentials: personal access token for local work; a service principal (OAuth machine-to-machine) for shared environments, with SELECT on the tables and ontology and permission to use the warehouse
- The approved ontology version created in Databricks
- [uv](https://docs.astral.sh/uv/) (installs the pinned Python 3.12 if missing; the package supports Python 3.11+), Git, Docker Desktop
- For shared environments: Kafka cluster, signal and dead-letter topics, produce permission, credentials, network access from the service to Databricks and Kafka
- Confirmed with the ingestion team: the real source provides a stable `transition_id` and `ingested_at`
- Agreed with consumer teams: they deduplicate on `signal_id`

## Configuration

Read by `Settings()` in [config.py](src/context_assembly/config.py) with pydantic-settings. `.env.example` lists every key with its default; copy it to `.env.<APP_ENV>` (`.env.dev` by default) and fill it in. Never commit real secrets: git ignores every `.env.*` file except `.env.example`.

- **Priority**, highest first: real environment variables, the `.env.<APP_ENV>` file, then the defaults below. A missing env file is not an error.
- **Optional keys:** leave them commented out or empty; an empty value (`KEY=`) counts as unset.
- **Checked at startup:** types, the ranges below, the allowed values, and the keys each choice needs (for example `SOURCE=databricks` needs the hostname, HTTP path and exactly one credential). An unknown key in the env file is an error, so typos are caught. Keys are case-sensitive (upper case).
- **Secrets** (`DATABRICKS_TOKEN`, `DATABRICKS_CLIENT_SECRET`, `KAFKA_SASL_PASSWORD`) are hidden in logs and reprs; read them with `.get_secret_value()`.

**Environment**

| Variable | Default | Purpose |
|---|---|---|
| `APP_ENV` | `dev` | Picks the env file `.env.<APP_ENV>`. Set it in the shell, not in the file. Allowed: `dev` |

**Scheduling**

| Variable | Default | Purpose |
|---|---|---|
| `POLL_INTERVAL_SECONDS` | `60` | Time between poll cycles. Must be above 0 |
| `SETTLE_SECONDS` | `30` | Ignore rows newer than this, to skip in-flight writes. 0 or more |
| `BATCH_SIZE` | `500` | Max rows per read. 1 to 10,000 |
| `MAX_BATCHES_PER_CYCLE` | `20` | Max batches read in one cycle. 1 or more |
| `MAX_BACKOFF_SECONDS` | `300` | Upper limit on the backoff after a failed cycle. Must be above 0 |

**Source**

| Variable | Default | Purpose |
|---|---|---|
| `SOURCE` | `databricks` | `databricks`, or `local` for the local stand-in |
| `REGISTRY_DIR` | `registry/signals` | Folder of signal definition YAML files |

**Databricks** (when `SOURCE=databricks`)

| Variable | Default | Purpose |
|---|---|---|
| `DATABRICKS_SERVER_HOSTNAME` | unset (example `adb-123.azuredatabricks.net`) | Workspace host |
| `DATABRICKS_HTTP_PATH` | unset (example `/sql/1.0/warehouses/abc123`) | SQL warehouse path |
| `DATABRICKS_TOKEN` | unset, secret | Personal access token, local dev only. Set this or the service principal, not both |
| `DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` | unset; the client secret is a secret | Service principal for shared environments |
| `DATABRICKS_CATALOG` / `DATABRICKS_SCHEMA` | `main` / `retail` | Where the tables live |
| `ONTOLOGY_TABLE` | `main.ontology.ontology_versions` | Table holding the ontology versions |

**Local stand-in** (when `SOURCE=local`)

| Variable | Default | Purpose |
|---|---|---|
| `LOCAL_DATA_DIR` | `sample_data` | Folder of sample data files |
| `LOCAL_DB_PATH` | `.state/local_source.db` | Local database that stands in for the Databricks tables |
| `LOCAL_ONTOLOGY_PATH` | `tests/fixtures/ontology_snapshot.json` | Ontology snapshot used instead of `ONTOLOGY_TABLE` |

**Kafka**

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address |
| `KAFKA_CLIENT_ID` | `context-assembly` | Client ID sent to the broker |
| `KAFKA_AUTH` | `plaintext` | `plaintext`, `msk_iam` or `sasl_scram` |
| `AWS_REGION` | unset | For `KAFKA_AUTH=msk_iam` |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | unset; the password is a secret | For `KAFKA_AUTH=sasl_scram` |
| `KAFKA_FLUSH_TIMEOUT_SECONDS` | `30` | Max wait for the producer to flush. Must be above 0 |

**State and operations**

| Variable | Default | Purpose |
|---|---|---|
| `CHECKPOINT_DB_PATH` | `.state/checkpoint.db` | Local checkpoint store |
| `PUBLISHED_RETENTION_DAYS` | `30` | Days published-signal ledger entries are kept for deduplication. 1 or more |
| `METRICS_PORT` | `0` | Port for the Prometheus metrics endpoint, 0 to 65535. `0` turns it off |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL` |

## Local setup and running

Upload the sample data to Databricks first (see [Sample data and expected results](#sample-data-and-expected-results)).

```bash
uv sync                       # create .venv (Python 3.12), install dependencies + dev tools
uv run pre-commit install     # once per clone: install the git hooks (see Code quality)
cp .env.example .env.dev      # fill in Databricks values (file name follows APP_ENV, default dev)
docker compose up -d          # local Kafka (planned): docker-compose.yml is empty
uv run context-assembly validate     # (planned) check registry against the approved ontology
uv run context-assembly trace --transition-id TRN-000021   # (planned) dry run: SQL, row, rule, payload, key
uv run context-assembly run-once     # (planned) one poll cycle
uv run context-assembly run          # (planned) scheduled loop
uv run pytest                 # (planned) no tests yet
```

`uv run` uses `.venv` without activating it. The `context-assembly` command is installed by `uv sync` but fails until `cli.py` defines `main()`.

To add a dependency: `uv add <package>` (or `uv add --dev <package>` for dev tools). Commit `pyproject.toml` and `uv.lock` together.

## Code quality

Every commit runs these checks through git hooks managed by pre-commit. Tool versions are pinned in `uv.lock`; settings are in `pyproject.toml` and `.pre-commit-config.yaml`.

| Check | Library | JS/TS equivalent | What it catches | When |
|---|---|---|---|---|
| Git hooks | [pre-commit](https://pre-commit.com/) | husky + lint-staged | Runs the checks below on staged files | Every commit |
| Lint | [Ruff](https://docs.astral.sh/ruff/) (`ruff check`) | ESLint | Unused imports, import order, likely bugs, security issues (for example SQL built from strings), naive datetimes, stray `print()` | Every commit |
| Format | Ruff (`ruff format`) | Prettier | Code style (Black-compatible, 100-character lines) | Every commit |
| Type check | [mypy](https://mypy.readthedocs.io/) (strict) + Pydantic plugin | `tsc` | Missing type annotations, wrong argument types, unknown or wrongly typed Pydantic model fields | Every commit |
| Commit message | [commitizen](https://commitizen-tools.github.io/commitizen/) | commitlint | Messages that do not follow Conventional Commits | Every commit (`commit-msg` hook) |
| File hygiene | [pre-commit-hooks](https://github.com/pre-commit/pre-commit-hooks) | — | Trailing whitespace, missing final newline, invalid YAML/TOML/JSON, merge-conflict markers, files over 1 MB, private keys | Every commit |
| Lockfile | `uv lock --check` | `npm ci` | `uv.lock` out of sync with `pyproject.toml` | Commits that change either file |

```bash
uv run pre-commit run --all-files   # every check on the whole repo
uv run ruff check --fix .           # lint and auto-fix
uv run ruff format .                # format
uv run mypy                         # type check (paths from [tool.mypy] in pyproject.toml)
uv run cz commit                    # write a Conventional Commit message interactively
```

**Commit messages** use the form `<type>(<optional scope>): <description>`. Types: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, `revert`. Examples: `feat(registry): check relationships against the ontology`, `fix(publisher): keep checkpoint when a delivery fails`.

Notes:

- mypy checks `src/` only. Add `"tests"` to `files` under `[tool.mypy]` once test files exist (mypy errors on a folder with no `.py` files).
- Hooks run locally and can be skipped with `git commit --no-verify`. CI is not set up yet.

## Adding a new signal

See [docs/adding-a-signal.md](docs/adding-a-signal.md) (currently empty). In short: add a YAML file under `registry/signals/`, reference only relationships that exist in the approved Databricks ontology, and use only the supported rule operators. Then run `context-assembly validate` and add scenario tests.
