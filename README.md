# Fiber messaging playground

A local learning demo: **application database + transactional outbox → Azure Event Hubs over Kafka → independent consumer groups**. The producer publishes directly with KafkaJS. React shows publication and processing progress using server-sent events (SSE).

## Read the walkthroughs

- [Architecture in plain English](docs/architecture-in-plain-english.md): each component, message flow, and failure behavior.
- [Follow Send 1 message through the code](docs/send-one-message-code-walkthrough.md): the files and functions involved in a click.
- [Backend architecture](docs/backend-architecture.md): module boundaries, transactions, checks, and scaling limits.

## Start on a new machine

Install and start Docker Desktop with Compose v2. A host Node.js installation and Azure account are not required.

```sh
make setup
# Read the Microsoft emulator license linked in .env.example.
# Set ACCEPT_EULA=Y in .env after accepting it.
make web
```

Open [the demo](http://localhost:58080). `WEB_HOST_PORT` overrides the browser port. `make up` and `make demo` start the same current application.

For host development, install Node.js 24 or newer, run `npm ci`, and use `npm run check` and `npm run build`. A backend watch loop uses `npm run watch:server` and `npm run watch:producer` in separate terminals. Supply `APP_DATABASE_URL`, Kafka settings, `CONSUMER_MONITOR_URL`, and `DEMO_CONTROL_API_KEY` for that host process. `npm run dev:web` serves the frontend with a proxy to the running API.

## Try the flow

1. Choose an encounter and click **Send 1 message**. The application commits its record, version, and outgoing work together, then its publisher sends directly to Event Hubs. Both groups process their own copy.
2. Turn **Producer** off and send 100. **Waiting in outbox** increases. Turn it on to publish those saved events.
3. Pause **Group A** and send again. Group B continues; A catches up when resumed. Selecting a tab only changes which group is displayed.
4. Run `make stop SERVICES=consumer`. The producer can continue saving and publishing. Consumer information is labeled unavailable or stale. Resume with `make restart SERVICES=consumer`.
5. Pause Producer, create an event, and restart `web`. The local pause setting, event, and publication progress survive. Turn Producer on to continue.

The pause switches stop Kafka workers while the application API stays running. An in-flight send can finish during a pause. Each feed shows at most 100 recent topic entries filtered to this application; totals include older saved records.

## Services and databases

| Service | Purpose | Host connection |
| --- | --- | --- |
| `web` | Producer API, local publisher, React assets, SSE | `http://localhost:58080` |
| `producer-db` | Application records and transactional outbox | `localhost:55434`, database `producer_app`, schema `public`, user `producer` |
| `consumer` | Kafka group readers and demo monitoring/control API | `localhost:58081` |
| `consumer-db` | Durable inboxes and group processing progress | `localhost:55433`, database `event_intake`, schema `public`, user `intake` |
| `eventhubs` | Microsoft's Kafka-compatible development emulator | Kafka bootstrap `localhost:59092` |
| `azurite` | Internal storage dependency of the emulator | Internal only |

The existing consumer database/user names and `intake-data` volume remain because they hold active history. The service is a consumer database, not a publishing queue. The producer has no connection to it. Its monitor client sends observation/control HTTP requests only; no event is transported through that API.

The optional `test-db` service uses database `demo_tests`, user `tester`, and port `55435`. It runs only for test tooling and keeps its data in temporary memory-backed storage. `tools` is a short-lived container for tests and Kafka readiness checks. Tests require `TEST_DATABASE_URL`, never a fallback to either application database.

### Current tables

| Producer table | Purpose |
| --- | --- |
| `app_messages` | Business records, per-event attempts, errors, broker coordinates, and `sent_at` |
| `app_outbox` | Immutable outgoing batches; `published_at` marks a fully acknowledged batch |
| `app_streams` | Allocated and contiguous published encounter versions |
| `app_settings` | Saved publisher pause setting |

| Consumer table | Purpose |
| --- | --- |
| `consumer_groups` | Group IDs, labels, and pause settings |
| `consumer_inbox` | Incoming payloads, source application, broker positions, and application results |
| `consumer_streams` | Each group's contiguous encounter progress |

```sh
make producer-db-shell
make consumer-db-shell
```

```sql
-- Producer database:
SELECT event_id, source_version, attempts, sent_at, partition_id, kafka_offset, last_error
FROM app_messages ORDER BY sequence DESC LIMIT 20;

-- Consumer database:
SELECT group_id, event_id, source_version, applied_at
FROM consumer_inbox ORDER BY id DESC LIMIT 20;
```

## Delivery and ordering

A successful button request confirms the local transaction. The publisher marks each event sent only after checking the broker acknowledgment, then commits that metadata and the published encounter cursor together. A partly published batch resumes its remaining events. A lost acknowledgment can cause a repeated send with the same ID and payload.

Ordering is per **application + tenant + encounter**. A source row lock allocates consecutive versions with the business save. Only the next version is eligible for publication; a failed predecessor blocks its own encounter while other encounters remain eligible. The consumer saves its inbox and applies contiguous versions in one transaction before advancing Kafka offsets. Duplicate IDs do not repeat application.

In this demo, applying an update means marking it processed and advancing its version. A real consumer must put its business database changes in that transaction too. External effects need their own duplicate-safe handling.

A permanently missing version requires repair; there is no automatic skip-gap or history-bootstrap service. Keep the two-partition count fixed while ordered traffic is active because changing it can change key routing.

The producer operates independently of consumer availability. The UI's waiting count compares source acknowledgments with observed results for that application, rather than reading broker lag directly. Counts can briefly differ while snapshots and acknowledgments catch up.

## Commands

```sh
make web               # Build and run the demo
make ready             # Verify authenticated Kafka readiness
make check-code        # Check TypeScript, architecture rules, and builds
make test              # Unit and isolated PostgreSQL/HTTP integration tests
make test-outbox       # Durable publication, failures, and monitoring independence
make test-ordering     # Source sequencing, inbox gaps, and Kafka offset safety
make test-messaging    # Actual Kafka traffic, pauses, restart, replay, and ordering
make test-all          # All current tests plus the Kafka exercise
make status
make logs SERVICES="web consumer"
make stop
make down              # Preserve application database volumes
```

`make test-unit` needs no running database or broker. `make test-db-shell` opens the temporary test database. For host integration tests, first run `make test-db`, then set `TEST_DATABASE_URL=postgresql://tester:tests-local-only@localhost:55435/demo_tests` when running `npm test`. Do not use an application database for tests.

## Cleanup and retained history

The obsolete authorization example, central intake API/publisher, fixtures, old frontend, legacy test suites, and their commands have been removed. The runtime no longer creates a `fiber` database or `webtest_*` schemas. The test database is separate from the two application databases.

On the first start after cleanup, transactional schema updates remove completed handoff metadata and rename the active consumer tables. They preserve event payloads, source attribution, group IDs, pause controls, broker coordinates, and ordering progress. The old publishing tables are dropped only after source attribution is copied into the inbox. An unconfirmed old publishing backlog or unfinished direct-Kafka migration causes cleanup to fail safely. Later starts are idempotent.

The local cleanup backup is under `.local/backups/before-unused-cleanup/`, which is ignored by Git and Docker. It contains the earlier source and database dumps. The active producer and consumer volumes are preserved.

The configuration now declares only `demo-messages` and `demo-messages-tests`. The already-running emulator is left in place to preserve its current event log; topic-configuration changes are loaded at its next normal restart.

## Local limits and recovery

PostgreSQL volumes survive normal container restarts and `make down`. **`make reset` deletes both application database volumes.** `make clean` removes generated build output only.

The emulator loses its broker log when restarted. Consumer catch-up is bounded by retention, and this demo does not automatically reconstruct previously acknowledged events after broker data loss. Backlog cleanup policies, multi-worker ownership, tenant permissions, permanent-failure handling, and production capacity still need deliberate designs. See [backend architecture](docs/backend-architecture.md).

Only the application code is TypeScript; the Node test harness is JavaScript and exercises compiled output. Docker's build stage includes frontend/compiler dependencies; its running backend installs only Express, KafkaJS, PostgreSQL, and their transitive dependencies.
