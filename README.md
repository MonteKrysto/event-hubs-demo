# Fiber: messaging playground

A split-screen learning demo: **application database + local outbox → central intake API + shared PostgreSQL queue → Azure Event Hubs over Kafka → two independent consumer groups**. The browser uses React and TypeScript; Node.js runs the APIs and real Kafka clients. Messages are simple encounter updates with stable IDs and source versions, separate from the original prior-authorization example.

## Backend architecture

The backend is strict TypeScript with Express APIs, feature modules, typed worker/repository interfaces, and small process entrypoints. Start with the [backend architecture guide](docs/backend-architecture.md) for the folder structure, dependency rules, transaction boundaries, testing strategy, and production scaling limits. Docker builds and checks the backend before running compiled JavaScript.

## Start

Install and start Docker Desktop with Docker Compose v2. No host Node.js installation or Azure account is required.

```sh
make setup
# Read the Microsoft emulator license linked in .env.example.
# Set ACCEPT_EULA=Y in .env after accepting it.
make web
```

Open [the messaging playground](http://localhost:58080). Override `WEB_HOST_PORT` in `.env` if needed. `make setup` preserves existing settings and data.

**Upgrading the existing messaging demo:** run `make web`. The ordering tables are added automatically; the emulator does not need restarting and existing data is preserved. Do not use `make reset` to upgrade: that deletes the databases.

**Only when upgrading from the original authorization-only configuration:** the added `demo-messages` and `demo-messages-tests` topics are loaded at emulator startup. Run `make restart SERVICES=eventhubs`, then `make web`. Restarting the emulator clears its temporary broker log; PostgreSQL data is preserved.

## Try it

1. Choose **Encounter 1001** and click **Send 1 message**. The application saves the message, version 1, and its outgoing batch in one transaction. Its sender hands the batch to central intake, which saves its own copy before replying. The central publisher sends to Event Hubs, then **Group A** and **Group B** independently process it. Both panes show **Encounter 1001 · v1**. Send another to get v2; choosing **Encounter 1002** starts that encounter's independent version sequence at 1. Existing encounters continue from their saved version.
2. Turn the **Producer** switch off and click **Send 100 messages**. **Waiting locally** increases. The app still saves messages, but does not hand them to central intake. Turn it on to drain the local outbox automatically.
3. Turn **Central publisher** off and send another message. The local sender can finish its handoff, but **Waiting centrally** increases. Turn the central publisher on to deliver it to Event Hubs. These switches control two different stages.
4. Select **Group A**, turn its consumer switch off, and send another 100 messages. **Group B** keeps processing. Select Group A: its **Waiting to process** counter grows. Turn it on to resume from its saved Kafka position. Selecting a group tab never pauses the other group. Each feed lists the newest update first; the processing order within an encounter is still v1, v2, v3.
5. Run `make stop SERVICES=intake`, then create a message. The app still saves it locally. The UI labels central information as unavailable or stale. Run `make restart SERVICES=web`: the local outbox survives. Finally, run `make restart SERVICES=intake` and watch automatic handoff and delivery resume. Keep both sender switches on for this exercise. Restarting either Node service preserves the broker; restarting the emulator does not.

Click a message to see its ID, partition, offset, or payload. Technical context stays in **What happens behind the scenes** at the bottom of the screen. Coral identifies the producer, blue identifies the consumer, and amber highlights waiting messages. Fonts are bundled locally for offline use. Both feeds show the latest 100 entries; older saved messages remain in PostgreSQL. Counts are totals, not just the visible entries.

The application sender switch pauses local HTTP handoffs. The central publisher and consumer switches disconnect their Kafka clients. These simulate worker outages without stopping the API that accepts application messages. A request already in progress can finish while switching off. A genuine connection failure keeps messages pending at the responsible stage, displays the error, and retries with bounded backoff. Consumers reconnect after failures.

## What is durable, and what is not

- **Before central intake:** the app commits its synthetic business records (`app_messages`) and immutable outgoing batch (`app_outbox`) in one local PostgreSQL transaction. Its HTTP response confirms this local save only. If intake is unavailable, batches stay local and retry with the same request and event IDs. A failed local transaction keeps neither business records nor an outbox entry.
- **Before Kafka:** central intake commits messages and a retry-safe request record to its separate PostgreSQL database before confirming acceptance. Only then does the app mark its batch handed off. If this reply is lost, the app retries the identical batch; central intake recognizes the duplicate. If the central publisher is off or Kafka is unavailable, accepted messages wait centrally until broker acknowledgment.
- **After Kafka:** a group saves the message in its PostgreSQL inbox before committing its Kafka offset. It applies only consecutive encounter versions and records its per-encounter progress in the same database transaction. A gap is saved durably without applying the later version; when the missing version arrives, the contiguous waiting updates are applied automatically. Committing the Kafka offset confirms durable receipt, which can precede application during a gap. Stable IDs and unique stream versions prevent repeated processing after replay. Different groups intentionally maintain their own copies and progress.
- **Local limits:** this is at-least-once delivery with deduplication, not an exactly-once guarantee. Consumer recovery is bounded by broker retention. The Event Hubs emulator loses its broker log when restarted; this demo does not automatically reconstruct previously acknowledged events after broker data loss. PostgreSQL volumes survive `make stop`, `make down`, and worker restarts; `make reset` deletes them. PostgreSQL itself must be available to accept messages.

The `web` process serves React, owns the application's local PostgreSQL database, and runs its outbox sender. It has no Kafka or central database credentials. The separate `intake` process owns the central queue, its Kafka publisher, and the two demo consumers. Consumer receipt storage remains centralized for this learning demo; production consumers should choose storage appropriate to their own processing. PostgreSQL advisory locks prevent two demo workers from owning the same local outbox or central queue concurrently. Each group has one consumer; this demonstrates independent group progress, not load balancing among several members of one group.

## Encounter ordering

The guarantee is **per sending application + tenant + encounter**. These three values form the Kafka key, encoded as a JSON array to avoid ambiguous separators. Different applications own independent version sequences even if their encounter identifiers match. One authoritative database must allocate versions for a given stream; two unrelated databases must not independently allocate versions using the same stream identity.

1. **Application save:** an `app_streams` row lock allocates consecutive versions, starting at 1, inside the transaction that saves business records and the immutable outbox payload. Concurrent saves serialize for that encounter. Rolled-back transactions and repeated request IDs consume no additional versions. A batch of 100 allocates 100 consecutive versions for the selected encounter. Versions are positive 64-bit integers represented as decimal strings in JSON.
2. **Local handoff:** the sender selects the earliest pending batch for each encounter. Its backoff blocks that encounter's later batches while other encounters remain eligible. An uncertain acknowledgment retries the original IDs, versions, and content.
3. **Central publication:** intake stores the supplied versions; it does not replace them with timestamps or central message numbers. Requests may arrive shuffled, but only `published_version + 1` is eligible for Kafka delivery. A version conflict returns `409` and rolls back the whole request. Broker acknowledgment and the published-version cursor commit together. A crash between broker acceptance and that commit may replay an event; consumers deduplicate it. Sending uses one in-flight Kafka request and the stable encounter key.
4. **Consumer application:** each group has its own per-encounter cursor and durable inbox. It processes only a contiguous prefix starting at 1. If v3 arrives before v2, v3 remains saved but unapplied. Receiving v2 applies both in order, in one transaction. Other encounters can proceed, including on the same Kafka partition. A durable `applied_order` records processing order independently of wall-clock timestamps. In this demo, applying a simple message means marking it processed and advancing that cursor; a real consumer must include its business database updates in the same transaction.

`make test-ordering` exercises concurrency, failures at both sending stages, conflicts, duplicate deliveries, persisted gaps, transactional application failures, and 64-bit precision. `make test-messaging` verifies real Kafka routing and per-group processing order, including actual HTTP arrival order **3, 1, 2** becoming processing order **1, 2, 3**, while an unrelated encounter continues.

If a version never arrives, the stream deliberately waits. Recovery must replay the missing original event with its original ID/key/version from the source or retained history. There is no automatic history-lookup service or skip-gap control in this demo. A new consumer joining after required history has expired needs an agreed snapshot/bootstrap process; silently starting at the first available version would violate this contract. External side effects such as emails need their own idempotency/outbox strategy.

The demo has two fixed partitions. Ordering does not impose a total order across different encounters. Keep the partition count stable while ordered traffic is active: changing it changes key routing and needs a drain/migration plan. Event Hubs preserves partition arrival order; it does not create business version order. See [Microsoft's partition guidance](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-scalability), [partition-count changes](https://learn.microsoft.com/en-us/azure/event-hubs/dynamically-add-partitions), and [KafkaJS processing controls](https://kafka.js.org/docs/consuming).

The upgrade preserves existing event IDs, payloads, and received history. Earlier unsequenced messages remain explicitly labeled **Earlier message**; they are not assigned invented versions. Previously saved unsequenced local batches can drain through the authenticated `/v1/legacy-events` compatibility endpoint. New ordered producers use `/v1/events`, which requires ordering metadata. The compatibility endpoint provides no encounter-ordering guarantee and is for draining old batches, not new integrations.

Event Hubs is the broker; Kafka is the protocol used by KafkaJS. There is no separate Apache Kafka or Confluent broker. Azurite is the emulator's internal storage dependency. Browser updates use server-sent events from the Node API; the browser does not connect to Kafka.

These group and offset behaviors follow the [KafkaJS consumer documentation](https://kafka.js.org/docs/consuming) and [Event Hubs terminology](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-features).

## Centralized intake storage

The application now also has its own **separate** PostgreSQL service, `producer-db`: database `producer_app`, user `producer`, local password `producer-local-only`, loopback port `55434` (`PRODUCER_POSTGRES_HOST_PORT` overrides it), and volume `producer-data`. `make producer-db` starts it; `make producer-db-shell` opens psql. `make web` creates its tables automatically. This models one application's local database; another application would own its own database/outbox, while sharing the central intake API.

| Local application table | Purpose |
| --- | --- |
| `app_messages` | Synthetic application business records |
| `app_outbox` | Immutable outgoing batches, attempts, and confirmed central handoff |
| `app_settings` | Application sender pause setting |
| `app_streams` | Authoritative per-encounter source version counter |

```sql
SELECT event_id, body, request_id FROM app_messages ORDER BY sequence DESC LIMIT 20;
SELECT request_id, message_count, attempts, handed_off_at, last_error
FROM app_outbox ORDER BY created_at DESC LIMIT 20;
```

The local outbox and central queue are separate delivery responsibilities. Local records remain after handoff for this learning demo; no automatic cleanup is implemented. Existing central history is preserved and is **not** copied into the new local database, so local created totals can be smaller than historical central totals. The UI shows waiting counts separately and uses event IDs to match messages across stages.

Start just the central database with `make intake-db`, or run `make web` for the complete system. The new PostgreSQL service is `intake-db`, database `event_intake`, user `intake`, local password `intake-local-only`, host port `55433`. Override the host port with `INTAKE_POSTGRES_HOST_PORT`. Data lives in its own `intake-data` Docker volume. The earlier `fiber` database on port `55432` remains available for the original command-line example.

`make web` stops the browser service before a one-time import, then starts intake and the browser again. The import preserves existing message IDs/numbers, pending retries, broker coordinates, pause settings, and received history. It leaves the original database untouched and records completion in `intake_imports`; subsequent starts skip importing. Do not reset volumes to upgrade. Direct `docker compose up web` during the first upgrade can fail safely if the old browser still owns its queue; use `make web`.

The intake API is published on loopback at `http://localhost:58081` (`INTAKE_HOST_PORT` overrides it). Server clients send `x-intake-api-key`; configure `INTAKE_API_KEY` in `.env`. The fallback `fiber-intake-local-only` is a local demo credential. The browser never receives this key; its Node server adds it to the internal HTTP request. This shared credential is not a production per-application/customer authorization design.

Applications can submit simple messages without any PostgreSQL connection:

```http
POST /v1/events
Content-Type: application/json
x-intake-api-key: fiber-intake-local-only

{
  "application_id": "example-app",
  "request_id": "10000000-0000-4000-8000-000000000001",
  "messages": [
    {
      "id": "20000000-0000-4000-8000-000000000001",
      "text": "Hello from another application",
      "tenant_id": "example-customer",
      "encounter_id": "encounter-123",
      "version": "1"
    }
  ]
}
```

A `202` response with `status: "accepted"` means the whole batch is durably stored, not that Event Hubs or a consumer has already processed it. Reuse the same request ID and exact message IDs, versions, and content after a timeout. An identical retry returns `duplicate: true`; conflicting request IDs, event IDs, or encounter versions return `409`. Up to 100 messages are accepted atomically. A missing earlier version delays publication for that encounter. New unsequenced requests are rejected with `400`. Different `application_id` values share the central database. This remains a simple demo contract, separate from the authorization schema and future SDK design.

Applications can still use central intake directly without a local database, but those clients must retain unconfirmed requests themselves if they need pre-acceptance recovery. This demo's producer instead has the local outbox described above. The browser also retains an unconfirmed local save's request ID in memory and reuses it when retrying the same send button. A browser refresh loses that in-memory request ID; this is not a production durable client-side command journal. Once the application's database has committed, its outbox handles central retries independently of the browser.

The central database currently contains:

| Table | Purpose |
| --- | --- |
| `playground_messages` | Central outgoing queue, sending app, attempts, and broker acknowledgments |
| `intake_requests` | Accepted requests and their original message lists for duplicate protection |
| `playground_groups` / `playground_controls` | Demo group and publisher pause settings |
| `playground_received` | Durable inbox, buffered gaps, and ordered application history, deduplicated per group |
| `playground_streams` | Published version for each application's tenant/encounter stream |
| `playground_consumer_streams` | Independently applied version for each group and stream |
| `intake_imports` | Completed one-time imports |

For example, `make intake-db-shell` opens psql, where you can inspect:

```sql
SELECT application_id, event_id, body, sent_at, attempts
FROM playground_messages ORDER BY sequence DESC LIMIT 20;
SELECT application_id, request_id, accepted_count, accepted_at
FROM intake_requests ORDER BY accepted_at DESC LIMIT 20;
```

Restarting `web` does not stop central delivery. Stopping `intake` prevents new central acceptance and pauses its workers; locally saved messages continue to accumulate safely in the application database. Restarting `intake` resumes local handoff, central delivery, and group progress. `make down` preserves all three PostgreSQL volumes (application, central intake, and legacy authorization demo); `make reset` deletes all three and their history. No Azure resources are created by these commands.

## Commands and code

| Command | Purpose |
| --- | --- |
| `make web` | Build and run the split-screen demo and its dependencies |
| `make check-code` | Compile strict TypeScript and check module boundaries and size limits |
| `make logs SERVICES="web intake"` | Follow application and central delivery errors |
| `make restart SERVICES=intake` | Restart central workers while keeping database and broker data |
| `make intake-db` | Start the dedicated central PostgreSQL database |
| `make intake-db-shell` | Inspect central storage with psql |
| `make producer-db` | Start the application's local PostgreSQL database |
| `make producer-db-shell` | Inspect application business records and local outbox |
| `make test-outbox` | Test atomic local saves, intake outages, lost acknowledgments, and safe retries |
| `make test-ordering` | Test per-encounter sequence allocation, retry isolation, conflicts, and consumer gap recovery |
| `make test-intake` | Test HTTP acceptance, duplicate protection, and the history import |
| `make test` | Run the full Node/database suite, including outbox and offset failure tests |
| `make test-messaging` | Exercise actual Kafka sends, independent groups, pauses, catch-up, and worker restart on a separate test topic |
| `make down` | Stop and remove containers while keeping PostgreSQL data |
| `make help` | Show all commands |

| File | Responsibility |
| --- | --- |
| `web/src/Playground.tsx` / `playground.css` | Split-screen React UI and live SSE subscription |
| `src/apps/producer.ts` / `src/playground/` | Process composition, application API, merged state, and SSE |
| `src/producer/postgres/` / `db/app-outbox.sql` | Atomic local business/outbox storage |
| `src/producer/outbox-sender.ts` | HTTP handoff and retry worker using typed ports |
| `src/messaging/ordering.ts` | Shared encounter identity, 64-bit version validation, and Kafka key definition |
| `src/producer/intake-client.ts` | Small HTTP adapter used by the demo; the future public SDK is not implemented |
| `src/intake/http/app.ts` | Authenticated central acceptance API, status, and demo worker controls |
| `src/intake/migration/import.ts` | One-time, non-destructive import from the previous shared demo database |
| `src/delivery/` | Separate publisher, consumer lifecycles, batch processing, and runtime coordination |
| `src/intake/postgres/` / `db/playground.sql` | Atomic acceptance, publication progress, consumer inbox, and read queries |
| `config/eventhubs.json` | Dedicated `demo-messages` and `demo-messages-tests` topics, each with 2 partitions |
| `tests/integration/playground.test.js` / `tests/acceptance/playground-acceptance.js` | Database failure tests and real broker acceptance exercise |

Production concerns such as redundant deployments, retention planning, source authentication, poison-message policy, and disaster recovery remain outside this local playground.

The original business scenario and command-line instructions follow. The older browser walkthroughs in `docs/` describe the previous Humata/Flow interface.

## Original authorization demo (command line)

```mermaid
flowchart LR
    H[Humata simulator: Node.js] -->|Kafka producer| EH[Azure Event Hubs emulator]
    AZ[Azurite] -. emulator dependency .-> EH
    EH -->|Kafka consumer: Node.js| S[History sink]
    S --> DB[(PostgreSQL event history)]
    DB -->|Explicit daily-style batch pull| F[Flow simulator: Node.js]
    CW[Identity crosswalk + synthetic claim] --> F
    F --> R[Saved review recommendation]
```

| Production concept | Local implementation |
| --- | --- |
| Humata | Node.js producer using KafkaJS and synthetic authorization events |
| Azure Event Hubs | Microsoft's official emulator, Kafka endpoint |
| Storage needed by the emulator | Azurite; internal to Compose |
| R1DP / Databricks sink and history | Node.js Kafka consumer writing PostgreSQL through `pg` |
| Agreed schema + schema registry | Proposed v1 JSON Schema in `schemas/`, validated with Ajv by producer and sink |
| CADM/data-platform crosswalk | Explicit mapping in `fixtures/crosswalk.json` |
| Humata-owned immutable evidence | Content-addressed `humata://` reference and SHA-256 of a synthetic fixture |
| Flow daily pull | On-demand `flow-pull` command reading a database snapshot and saving a batch result |

R1DP, Databricks, Humata, Flow, and a registry service are represented by local substitutes. This proves transport, persistence, identity matching, and interpretation for one synthetic integration. It does not prove real platform interoperability, clinical correctness, an agreed production contract, or customer value. PostgreSQL stands in for R1DP; it is not a Databricks emulator.

No cloud account, Azure resources, or real patient data are needed. Initial image/package downloads require internet access; the running scenario is local. KafkaJS is a client library; there is no separate Apache Kafka or Confluent broker.

## Start and run

Prerequisites: Docker Desktop running with Docker Compose v2. The images support native Apple Silicon and x86-64. All commands below run in containers, so no host Node.js installation is required.

The browser on this branch is the messaging playground described above. The original Humata/Flow command-line demo remains available through `make demo`, `make produce`, and `make flow-pull`. Its earlier UI source and walkthroughs are retained for reference, but the browser routes now show the playground.

The Makefile provides shortcuts for the full workflow:

```sh
make setup       # Create .env if missing and build the Node.js image.
# Review the emulator license and set ACCEPT_EULA=Y in .env.
make demo        # Build, start the services, publish, receive, and run Flow.
make help        # List every target.
```

`make setup` preserves an existing `.env`. `make demo` (also available as `make run`), `make produce`, and `make flow-pull` start the services automatically. Make checks the configured license acceptance before starting the emulator.

| Command | Purpose |
| --- | --- |
| `make up` / `make ready` | Build/start the services; optionally wait for Kafka readiness |
| `make web` | Start the split-screen messaging playground |
| `make produce` / `make flow-pull` | Publish the saved scenario / run Flow's batch |
| `make inspect` / `make db` | Inspect saved data / open PostgreSQL's interactive client |
| `make sample > scenario.json` | Generate fresh event JSON; build output goes to stderr |
| `make test-unit` | Run domain tests without starting services |
| `make test` | Run the Node.js suite against PostgreSQL |
| `make test-recovery` | Test HTTP webhook failures, duplicates, outbox retries, and paginated API recovery |
| `make test-acceptance` | Run the original authorization Kafka acceptance exercise |
| `make test-messaging` | Run the messaging playground Kafka acceptance exercise |
| `make test-all` | Run the database suite and both Kafka acceptance exercises |
| `make status` / `make logs SERVICES=sink` | Show containers / follow receiver logs |
| `make stop` / `make down` | Stop / remove containers while preserving database data |
| `make restart SERVICES=sink` | Restart only the receiver |
| `make reset` | **Delete PostgreSQL data** and remove this demo's containers |

Pass application options through `ARGS`, using `/workspace` paths for files in this project:

```sh
make produce ARGS="--file /workspace/scenario.json --duplicate"
make flow-pull ARGS="--claims /workspace/my-claims.json"
```

`make reset` leaves services stopped; run `make demo` afterward for a fresh scenario. Restarting the emulator discards its transport state, while PostgreSQL retains history unless explicitly reset. The Docker Compose equivalents and the receiver-outage exercise follow below.

For a fresh checkout, create the local settings file:

```sh
cp .env.example .env
```

Read the [Microsoft emulator license](https://github.com/Azure/azure-event-hubs-emulator-installer/blob/main/LICENSE), then set `ACCEPT_EULA=Y` in `.env` to accept it. The example defaults to `N`.

```sh
docker compose up -d --build sink
docker compose run --rm --no-deps app demo
```

The build installs dependencies from `package-lock.json`. Compose waits for PostgreSQL's health check before starting the sink, and the app waits for authenticated Kafka topic metadata before publishing or consuming.

The demo sends **five messages**: four different events and an exact replay of the approval. Look for:

```text
READY: Kafka endpoint exposes prior-authorization with 2 partitions
1. HUMATA: publishing four states plus a duplicate approval
BROKER ACK: {"topic":"prior-authorization","partition":...,"offset":"..."}
2. HISTORY: all five deliveries received, four unique events persisted; triggering Flow's daily pull
...
"recommendation": "dispute_candidate"
"authorization_number": "AUTH-DEMO-2026"
...
PASS: Kafka send + receive, PostgreSQL history, identity crosswalk, and Flow batch interpretation
```

PostgreSQL contains four unique scenario events, five delivery receipts, and a Flow batch result. The approval's evidence reference accompanies the recommendation. The CLI’s four states share one synthetic evidence fixture for simplicity. Browser decisions use individual synthetic records matching each decision; older browser events keep their original references and clearly label the reused fixture. A real producer would reference source-owned evidence for each state.

Re-running `demo` reuses event IDs saved in PostgreSQL. Broker offsets advance and new delivery receipts appear, while the unique history stays at four events. Each successful run saves another Flow batch. A new receipt is required for every message sent in that run: old history alone cannot make the check pass if the receiver is stopped.

## See each step separately

Start the services as above, then watch reception in one terminal:

```sh
docker compose logs -f sink
```

In another terminal:

```sh
# Publish four states without triggering Flow.
docker compose run --rm --no-deps app produce

# Inspect events, delivery receipts, rejections, and earlier Flow batches.
docker compose run --rm --no-deps app inspect

# Trigger the daily-style query now instead of waiting a day.
docker compose run --rm --no-deps app flow-pull
```

Wait for the sink's `stored` or `duplicate` messages before pulling. `demo` waits automatically. Flow never subscribes directly to Event Hubs. It sees the history persisted by the time of its pull; a pull before any events returns `manual_review`.

The sink receives continuously. The daily boundary is represented by an explicit command; no scheduler is installed. Each pull uses a PostgreSQL **REPEATABLE READ full-history snapshot**, not an incremental export. It saves the result and a `through_ingest_id` in one transaction. IDs and Kafka offsets are represented as strings where needed to preserve 64-bit precision. Sequence gaps are normal after duplicate inserts.

## Inspect PostgreSQL directly

Use the bundled database client:

```sh
docker compose exec postgres psql -U fiber -d fiber
```

Then explore:

```sql
-- Event payloads and their original broker coordinates.
SELECT ingest_id, payload->>'status' AS status, source_sequence,
       topic, partition_id, kafka_offset
FROM events ORDER BY ingest_id;

-- Every delivery, including replays.
SELECT id, result, event_id, partition_id, kafka_offset
FROM receipts ORDER BY id;

-- Invalid messages remain inspectable.
SELECT id, reason, raw_base64 FROM rejections ORDER BY id;

-- Flow changes only when a batch is pulled.
SELECT id, pulled_at, report->'decisions' AS decisions
FROM flow_batches ORDER BY id;

-- Quit psql with: \q
```

For a desktop database client, use host `localhost`, port `55432`, database `fiber`, user `fiber`, and password `fiber-local-only`. These are disposable local demo credentials. Only loopback is published. Change the host port using `POSTGRES_HOST_PORT` in `.env` if needed.

The tables are defined in `db/schema.sql` and initialized by the application. Both sink and CLI serialize initialization safely. `demo_scenarios` stores the default event array so replay IDs survive application and database restarts.

## Understand the code and event

| File | Start here to learn |
| --- | --- |
| `src/infrastructure/kafka/` / `src/authorization/transport/` | KafkaJS configuration, readiness, producer acknowledgments, consumer, and manual offsets |
| `src/authorization/postgres/history.ts` | Parameterized PostgreSQL queries, transactions, deduplication, quarantine, and Flow snapshots |
| `src/authorization/domain/index.ts` | Synthetic events, schema validation, identity mapping, and interpretation |
| `src/apps/cli.ts` / `src/authorization/cli/` | CLI entrypoint, commands, and end-to-end verification |
| `db/schema.sql` | Event history, receipts, rejections, Flow batches, and replay fixtures |
| `schemas/prior-authorization.v1.json` | Proposed event contract |

Generate a fresh JSON example to inspect or edit:

```sh
docker compose run --rm --no-deps app sample > scenario.json
```

| Field | Purpose |
| --- | --- |
| `event_id` | Stable fact identifier; unchanged on retry/replay |
| `event_type`, `schema_version` | Contract and version |
| `tenant_id` | Scopes identity to a synthetic customer |
| `source_account_id`, `source_encounter_id` | Humata identifiers, mapped explicitly to Flow identifiers |
| `source_sequence` | Increasing revision for the source account/encounter; resolves late arrival |
| `occurred_at`, `published_at` | Source business time versus publication time |
| `status` | `not_required`, `required`, `attempted`, `submitted`, `approved`, or `denied` |
| `authorization_number`, `valid_from`, `valid_to` | Required on approval; service-date coverage is inclusive |
| `evidence.uri`, `evidence.sha256` | Reference to source-owned evidence and its expected content hash |

The timeline is fixed in October 2026 to make the demo repeatable. Flow uses the claim's fixed service date, not today's date. Publication time reflects creation of the saved scenario; replay preserves the original payload. Revision and identity conventions would need agreement with Humata.

The Kafka key is `[tenant_id, source_encounter_id]`. With the configured partition count, the same encounter goes to the same partition. Kafka has no global ordering across partitions. Flow chooses the highest source sequence rather than the last-arriving event.

The schema file is a draft contract, not a registry. The emulator does not support Azure schema registry integration. Clinical state-transition rules are not enforced. The `humata://` URI is not a live document endpoint; Flow preserves its reference and hash without fetching a real source document. No evidence files are uploaded into shared storage.

## Learning exercises

**Replay a delivery.** Run `demo` twice, then query `events` and `receipts`. The unique event count stays fixed while receipts grow. JSON property order does not affect equality, but changing content while retaining an event ID is quarantined.

**Try a later denial.** Generate `scenario.json`, keep only its approval event, assign a new UUID to `event_id`, set `source_sequence` to `5`, and change `status` to `denied`. Keep the file as a JSON array with the same source identity.

```sh
docker compose run --rm --no-deps app produce --file /workspace/scenario.json
# Wait for the sink's stored message.
docker compose run --rm --no-deps app flow-pull
```

Flow now returns `manual_review`, even though the old approval remains in history. Replaying sequence 4 cannot override sequence 5. The default `demo` approval check will fail until you reset the database or publish a suitable later approval.

A newly generated four-event sample has fresh IDs. Publishing it over an existing sequence 1–4 timeline correctly creates revision conflicts. Use the saved default scenario for replay, or use a new encounter with its own crosswalk and claim.

**Break the crosswalk.** Copy `fixtures/crosswalk.json`, change the source encounter, and run `flow-pull --crosswalk /workspace/your-crosswalk.json`. Flow returns `manual_review` with an unresolved identity. Duplicate and many-to-one ambiguous mappings fail the batch instead of guessing.

**Change the service date.** Copy `fixtures/claims.json`, set `service_date` to `2026-11-01`, and run `flow-pull --claims /workspace/your-claims.json`. The October approval no longer covers the claim. Real matching would also require payer, procedure, authorization scope, and other agreed rules.

**Stop the receiver.** Run `docker compose stop sink`, then `docker compose run --rm --no-deps app demo --timeout 3`. Broker acknowledgments can succeed, but the demo must fail because there are no new receiver receipts. Restore it with `docker compose start sink`, then rerun the demo. Pending deliveries are handled safely.

## Delivery and database behavior

The producer validates the entire input before sending and awaits Kafka acknowledgments. An acknowledgment proves broker receipt, not PostgreSQL persistence or Flow processing. The demo separately waits for the corresponding receiver receipts by topic, partition, and offset after its starting receipt cursor.

The Node.js consumer disables automatic offset commits. For each delivery it commits an event or a rejection **and its receipt in one PostgreSQL transaction**, then explicitly commits the next Kafka offset. A crash after the database commit but before the Kafka commit causes redelivery; uniqueness on `event_id` and source revision prevents duplicate facts. Concurrent copies are handled with PostgreSQL's unique constraints and `ON CONFLICT`. This is at-least-once delivery with application deduplication, not end-to-end exactly-once delivery.

Malformed JSON, invalid schema, wrong keys, tombstones, and conflicting events go into `rejections` with the original bytes encoded as base64. The consumer then commits past them so a bad message does not block its partition. This quarantine is a PostgreSQL table, not a Kafka dead-letter topic. Replaying rejected content after correction is a manual exercise.

Database failures roll back both the event and receipt and propagate to the consumer. The failed delivery's Kafka offset is not committed. The sink exits on a consumer crash and Compose restarts it to retry. The application inserts history and never updates existing event payloads, but this is not a hardened immutable/WORM database.

Kafka coordinates are diagnostic, not globally unique: offsets can restart after the emulator restarts. A receipt cursor identifies new observations independently of broker offset reuse.

## Tests

Start the services and build the image first, then run the Node test suite:

```sh
docker compose run --rm --no-deps --entrypoint npm app run test:compiled
```

The suite includes domain tests, tests against **real PostgreSQL** in disposable isolated schemas, and checks that failed storage prevents Kafka commits. It covers duplicate/concurrent delivery, conflicting revisions, malformed events, tenant isolation, ambiguous mappings, date coverage, atomic rollback, saved replay IDs, and 64-bit offsets.

Run the actual Kafka acceptance exercise:

```sh
docker compose run --rm --no-deps --entrypoint npm app run test:acceptance
```

It starts a Node consumer, publishes a separate encounter in reverse sequence order, sends a duplicate and invalid JSON, verifies four stored facts and quarantine, then confirms Flow selects the approval. It uses the dedicated `prior-authorization-tests` event hub and a disposable PostgreSQL schema, leaving the default scenario untouched.

For host development, install Node.js 24+, run `npm ci`, and use `npm run test:unit` for unit tests. PostgreSQL-backed tests also need `DATABASE_URL`, for example `postgresql://fiber:fiber-local-only@localhost:55432/fiber`. The tested Kafka path keeps clients inside Compose to avoid broker-address differences between host and container networking.

## Stop and reset

Stop this project's services while preserving PostgreSQL data:

```sh
docker compose down
```

Start again using the original `up` command. The `postgres-data` volume retains history, receipts, saved scenario IDs, and Flow batches. The emulator's own events and broker state are disposable. Replaying `demo` repopulates the transport and deduplicates against PostgreSQL.

To delete this demo's PostgreSQL data and start fresh:

```sh
docker compose down -v
docker compose up -d --build sink
docker compose run --rm --no-deps app demo
```

If upgrading from the earlier Python/SQLite prototype, that old `history` Docker volume is left untouched and unused. The active implementation creates a fresh PostgreSQL scenario; it does not migrate old synthetic SQLite batches.

## Configuration and troubleshooting

| Setting | Default | Meaning |
| --- | --- | --- |
| `ACCEPT_EULA` in `.env` | `N` in the example | Set `Y` after accepting emulator terms |
| `KAFKA_HOST_PORT` | `59092` | Host mapping of Kafka port 9092 |
| `EMULATOR_HEALTH_PORT` | `55300` | Host mapping of emulator HTTP port 5300 |
| `POSTGRES_HOST_PORT` | `55432` | Host mapping of PostgreSQL port 5432 |
| `WEB_HOST_PORT` | `58080` | Host mapping of the local React interface and API |
| `DATABASE_URL` in app environment | Local `fiber` PostgreSQL database | Node PostgreSQL connection string |
| `DB_SCHEMA` in app environment | `public` | PostgreSQL schema; tests use isolated schemas |
| `KAFKA_BOOTSTRAP_SERVERS` in app environment | `eventhubs:9092` | Kafka address inside Compose |
| `EVENTHUB_CONNECTION_STRING` in app environment | Local development connection string | SASL password; not an Azure credential |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Emulator protocol; use `SASL_SSL` in Azure |
| `EVENTHUB_NAME` | `prior-authorization` | Event hub / Kafka topic |
| `KAFKA_GROUP_ID` | `r1dp-sink` | Sink consumer group |
| `KAFKAJS_LOG_LEVEL` in `.env` or shell environment | `error` | Kafka client verbosity; `debug` includes expected shutdown resets |

Host port settings are read from `.env`; application settings are in the shared Compose environment block. PostgreSQL, Kafka, and emulator HTTP host ports bind only to loopback. Azurite stays internal.

```sh
docker compose ps -a
docker compose logs --tail 100 eventhubs sink postgres
docker compose run --rm --no-deps app ready
docker compose run --rm --no-deps app inspect
```

- **Startup timeout:** check the license setting, Docker resources, and emulator logs. Connection refusals can appear briefly before startup finishes.
- **Port already allocated:** select an unused host port in `.env` and run `up` again. The defaults avoid the other projects running on this machine.
- **PostgreSQL unavailable:** check its health and logs. `--no-deps` commands assume the services were already started.
- **Expected disconnects:** a narrowly scoped KafkaJS logging patch records `ECONNRESET` at DEBUG only after a local socket shutdown with no pending or in-flight requests. Active resets, connection refusals, timeouts, and other errors retain ERROR severity. Request rejection and retry behavior are unchanged. Use `KAFKAJS_LOG_LEVEL=debug make produce` to include the expected shutdown diagnostics. Raw emulator logs can still contain tenant and AMQP teardown warnings; use `make logs SERVICES=sink` to focus on application processing.
- **Node 24 timer warning:** the pinned KafkaJS version has an upstream idle-timer bug. `scripts/patch-kafkajs.js` applies a narrow install-time fix for [issue #1751](https://github.com/tulios/kafkajs/issues/1751), skipping scheduling when no request or throttle is pending. Installation fails if the dependency source no longer matches. Do not bypass lifecycle scripts when installing this project.
- **Processor mismatch on Apple Silicon:** remove any forced Intel platform, run `docker compose pull eventhubs`, then run `up` again for the native image.
- **Event acknowledged but missing from history:** inspect sink logs and `rejections`. Broker receipt is only the first checkpoint.
- **Code, schema, or bundled fixture changes:** rebuild with `docker compose up -d --build sink`. SQL edits are not an automatic migration system for existing tables. Custom input files can be read directly from the read-only `/workspace` mount.
- **Entity configuration changes:** recreate the emulator after editing `config/eventhubs.json`; the demo does not create topics through a client management API.

## Moving toward the real POC

1. Agree with Humata and the data-platform team on event identity, revisions, corrections, schema ownership, and crosswalk ownership.
2. Connect to an Azure Event Hubs namespace using Kafka with `SASL_SSL`, real credentials or the agreed identity mechanism, and sender/receiver access.
3. Register and govern the agreed schema through the selected registry; checked-in validation does not test registry compatibility policies.
4. Replace PostgreSQL ingestion with the actual R1DP/Databricks pipeline, preserving raw events, metadata, rejections, replay behavior, and durable checkpoints.
5. Replace the fixture crosswalk and manual batch with approved identity data and Flow's actual daily R1DP interface.
6. Validate source evidence access, integrity, authorization scope, and customer-specific interpretation with the owning systems.

This excludes Flink, cross-system aggregation, a shared operational read model, orchestration, and evidence relocation. It does not establish business value or resolve whether an overlapping customer should gate the MVP.

## References

- [Microsoft: Event Hubs emulator overview and limitations](https://learn.microsoft.com/en-us/azure/event-hubs/overview-emulator)
- [Microsoft: Local Compose setup and Kafka authentication](https://learn.microsoft.com/en-us/azure/event-hubs/test-locally-with-event-hub-emulator)
- [KafkaJS: Producing messages](https://kafka.js.org/docs/producing)
- [KafkaJS: Consuming messages and manual offset commits](https://kafka.js.org/docs/consuming)
- [node-postgres: Transactions](https://node-postgres.com/features/transactions)
