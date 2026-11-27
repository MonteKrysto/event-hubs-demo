# Backend architecture

The backend is a modular Node.js application written in strict TypeScript. Express handles HTTP; small workers handle local outbox delivery and Kafka publication/consumption. One repository builds several process entrypoints. Feature boundaries provide room to grow without introducing an independent service for every function.

The existing message contract, databases, duplicate protection, encounter ordering, and original authorization example are preserved. This restructuring provides maintainable application boundaries; it does not add distributed worker coordination or make the demo production-ready by itself.

## Process entrypoints

Files under `src/apps/` assemble dependencies, start processes, and arrange shutdown. Importable feature modules do not open listening ports or automatically start workers.

| Entrypoint | Compose service or command | Responsibility |
| --- | --- | --- |
| `apps/producer.ts` | `web` | Application database, local outbox sender, playground HTTP API and SSE |
| `apps/intake.ts` | `intake` | Central acceptance API and the demo's publisher/consumer workers |
| `apps/migrate.ts` | `intake-migrate` | Guarded one-time import of earlier history |
| `apps/cli.ts` | `app`, `sink` | Original authorization CLI and history receiver |
| `apps/authorization.ts` | Optional original API | Retained authorization/webhook teaching example |

Compose runs emitted JavaScript from `dist/server/apps/`. PostgreSQL, Event Hubs, and Azurite remain infrastructure alongside these processes. React remains a separate frontend.

## Source layout

```text
src/
  apps/                     Process composition and startup
  messaging/                Message contracts, identity, ordering, decoding
  producer/
    ports.ts                Application/outbox repository and intake interfaces
    outbox-sender.ts         Durable HTTP handoff worker
    intake-client.ts        Internal HTTP client adapter
    postgres/               Local business/outbox transactions and queries
  intake/
    validation.ts           Normalize and validate incoming requests
    ports.ts                Acceptance and health-check interface
    http/                   Express API and response handling
    postgres/               Atomic acceptance, publication, inbox, snapshots
    migration/              Read, copy, and guard earlier history
  delivery/
    ports.ts                Repository and Kafka client interfaces
    publisher.ts            Broker publication and acknowledgments
    consumers.ts            Consumer-group lifecycle
    batch.ts                Save-before-offset processing
    runtime.ts              Worker coordination and pause controls
  playground/
    snapshot.ts             Merge local and central state, including outages
    http/                   Browser API composition and routes
  authorization/
    domain/                 Authorization validation and claim interpretation
    postgres/               Original history, quarantine, and Flow queries
    demo/                   Scenario, evidence, publication, and review slices
    integration/            Vendor simulator, webhook receiver, API recovery
    transport/              Original authorization producer and receiver
    http/                   Original teaching API
    cli/                    CLI parsing and command workflows
    contracts.ts            Authorization contracts also used by the frontend
  infrastructure/
    postgres/               Connection pools and transaction lifecycle
    kafka/                  KafkaJS configuration, readiness, health checks
    http/                   Input checks, security, SSE, snapshot feeds, shutdown
  shared/                   Assets, errors, and basic value guards
```

Files are grouped by responsibility within a feature. An outbox operation belongs with the producer; a central inbox operation belongs with intake. A generic `services/` or `utils/` directory would obscure those ownership boundaries.

The authorization module is the retained teaching scenario. It is isolated from the simpler messaging demo; new messaging features do not need to depend on it. Small facade classes keep its public operations stable while scenario, publication, evidence, review, webhook, and recovery work live in separate modules.

## Dependency direction

Applications assemble adapters and workers. The outbox sender depends on `OutboxRepository` and `IntakePort`. Kafka workers depend on `DeliveryRepository` and narrow Kafka client interfaces. A worker does not reach through a repository to its PostgreSQL pool.

The main interfaces are:

| Interface | What it separates |
| --- | --- |
| `OutboxRepository` | Handoff/retry policy from local PostgreSQL operations |
| `ApplicationRepository` | Application saves and snapshots from Express routes |
| `IntakePort` | The source application from the central HTTP implementation |
| `AcceptanceRepository` | Central HTTP acceptance from database implementation |
| `DeliveryRepository` | Publication/consumer lifecycles from durable state |
| `KafkaFactory` | Worker behavior from concrete KafkaJS connections |

Production adapters are selected explicitly in `apps/`. Unit tests can substitute lightweight in-memory adapters. Database integration tests use real PostgreSQL transactions instead of pretending a database commit succeeded.

HTTP handlers translate requests and responses. Request data starts as untrusted input and is checked at HTTP/domain boundaries. Kafka payload decoding checks identity, version, and key before persistence. TypeScript does not replace runtime validation.

Cross-cutting infrastructure can depend on shared primitives and message types, but not feature implementations. Domain rules do not import HTTP or PostgreSQL adapters. Features cannot import process entrypoints.

## Transactions and ordering

Repository operations preserve the original commit boundaries:

1. The producer commits its business records, consecutive encounter versions, and immutable outbox payload together.
2. Central intake commits request deduplication and all accepted events before acknowledging the handoff.
3. Central publication records the broker acknowledgment and published-version cursor together.
4. Each consumer commits its inbox and contiguous processing progress before advancing Kafka offsets.

There is no transaction spanning the application database, central database, and Event Hubs. Stable IDs, ordering keys, version checks, durable retries, and deduplication bridge those boundaries. Splitting an implementation into helpers must not split its transaction.

The central inbox stores an early version durably while withholding its processing. The missing predecessor releases the contiguous sequence. The ordering guarantee is per application, tenant, and encounter; it is not a total order across the system.

## Size and type checks

`npm run check` checks backend types, architecture rules, and frontend types. `npm run build` runs the architecture checks and compiles both applications. `make check-code` performs the checked container build without requiring host Node.js.

The architecture check uses the compiler AST and enforces these limits for backend source:

- 250 lines per module.
- 150 lines per class.
- 80 lines per function body, including nested callbacks and methods.
- No explicit `any` or TypeScript suppression comments.
- No forbidden dependency directions.

These are regression guardrails. Split by a meaningful responsibility rather than creating arbitrary numbered files to satisfy a count. The check uses the API of the pinned TypeScript compiler; review that tooling when upgrading TypeScript.

`tsconfig.server.json` enables strict checking, unused-code checks, source maps, and `noEmitOnError`. Backend output is cleaned before a full build so renamed or deleted modules cannot survive as stale JavaScript.

## Tests

```text
tests/
  unit/          Pure rules, worker ports, HTTP feed behavior, logging checks
  integration/   PostgreSQL transactions and actual local HTTP endpoints
  acceptance/    Real Event Hubs traffic on isolated test topics/groups
  helpers/       Per-test database fixtures and shared setup
```

The Node test runner exercises the compiled backend that Docker deploys. Test harnesses remain JavaScript; backend application code is TypeScript. Existing tests cover rollback, lost acknowledgments, duplicate IDs, ordering gaps, concurrent saves, consumer offset safety, and webhook/API recovery. Focused worker tests require no database or Kafka connection.

```sh
make test-unit       # No running infrastructure required
make test            # Unit tests and PostgreSQL/HTTP integration tests
make test-ordering   # Producer and consumer ordering cases
make test-messaging  # Real Kafka delivery, pauses, replay, ordering
make test-acceptance # Original authorization transport and Flow exercise
```

For development with Node.js 24 or newer and dependencies installed:

```sh
npm run check
npm test
npm run build
```

Database integration tests require `DATABASE_URL`; for the default local demo use `postgresql://fiber:fiber-local-only@localhost:55432/fiber`. Avoid pointing test commands at a production database. They create and remove isolated test schemas.

For a host development loop, run `npm run watch:server` in one terminal and `npm run watch:producer` in another after an initial `npm run build:server`. Configure `APP_DATABASE_URL`, `INTAKE_BASE_URL`, and `INTAKE_API_KEY` for the local services. `make web` remains the complete container-based workflow.

## Scaling this structure

HTTP composition, repository operations, publisher behavior, and consumer lifecycles can evolve independently. New features should keep their public contracts small, accept dependencies explicitly, and place database operations inside the owning feature's transaction boundary.

The demo currently runs central HTTP and workers in one process and permits one worker owner per topic/database through an advisory lock. Starting more identical intake containers is not a scale-out strategy. Production scale-out needs separate worker deployment, durable control/status reporting, safe leasing or partition ownership, bounded queues, retention/recovery policy, and appropriate per-key concurrency. The module boundaries make that work possible without embedding those concerns in Express routes.

A future SDK can reuse the message contracts and ordering rules, but should expose deliberate, versioned public APIs rather than exporting database adapters or demo controls. The current HTTP client is an internal adapter, not a published SDK.
