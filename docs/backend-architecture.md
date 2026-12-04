# Backend architecture

Start with [the architecture in plain English](architecture-in-plain-english.md) or [the code walkthrough](send-one-message-code-walkthrough.md).

This is a modular Node.js/Express backend in strict TypeScript. The current path is **local transactional outbox → Event Hubs Kafka → independent consumer groups**. There is no central acceptance service or staging database in the publication path.

## Entry points

| File | Process | Responsibility |
| --- | --- | --- |
| `src/apps/producer.ts` | `web` | Source database, direct Kafka publisher, frontend API, SSE |
| `src/apps/consumer.ts` | `consumer` | Group readers, consumer database, monitoring/control API |
| `src/apps/ready.ts` | Short-lived tool | Authenticated Kafka metadata readiness check |

The producer's startup dependencies are its database and Event Hubs. Consumer monitoring is a read/control dependency of the screen only. Its API has no event-ingestion route and its process creates no publisher.

## Source layout

```text
src/
  apps/                         Process composition and shutdown
  messaging/                    Event/outbox types, ordering keys, decoding
  producer/
    ports.ts                    Application saves and pause control contracts
    publication-ports.ts        Durable publication repository interface
    publication-message.ts      Stable broker payload and key
    outbox-publisher.ts         Direct Kafka send/retry lifecycle
    postgres/
      store.ts                  Application store facade and ownership lock
      controls.ts               Durable producer pause setting
      save-messages.ts          Business records + immutable batch + allocated versions
      publication.ts            Event selection, broker ack transaction, backoff
      publication-snapshot.ts   Producer progress queries
  consumer/
    ports.ts                    Monitor contract
    runtime.ts                  Consumer-only lifecycle and serialized controls
    client.ts                   Monitor HTTP client; never transports events
    http/app.ts                 Authenticated observation and pause API
    postgres/
      store.ts                  Consumer-only repository and ownership lock
      inbox.ts                  Durable receipt and contiguous application
      snapshot.ts               Inbox-based group progress
  delivery/
    ports.ts                    Narrow Kafka client and consumer repository contracts
    consumers.ts                Group connections and batch callbacks
    batch.ts                    Save-before-offset processing
  playground/
    snapshot.ts                 Source progress + optional consumer observation
    http/                       Browser routes, assets, SSE
  infrastructure/               PostgreSQL, Kafka settings, HTTP/SSE lifecycle
  shared/                       Assets, errors, topic config, basic validation
```

Feature workers use interfaces rather than reaching into a database pool. `apps/` chooses concrete adapters. HTTP handlers validate untrusted data and translate requests/responses; Kafka decoding validates payloads and ordering keys before persistence.

## Transaction boundaries

1. Source save commits business records, an immutable outgoing batch, and allocated encounter versions together.
2. Broker acknowledgment recording commits per-event send metadata, the contiguous published cursor, and the completed-batch marker together, after Kafka replies.
3. Consumer application commits its inbox and contiguous encounter progress before Kafka offsets advance.

No transaction spans PostgreSQL and Kafka. Stable IDs/payloads, version checks, durable retries, and duplicate-safe inbox handling bridge that boundary. Partial batches resume their remaining events. Early versions can be stored durably without being applied until their missing predecessor arrives.

## Storage and schema updates

`db/app-outbox.sql` defines only source records, batches, stream cursors, and pause settings. `db/consumer.sql` defines only consumer groups, inboxes, stream cursors, and the application-order sequence.

Both run under an initialization transaction and advisory lock. The consumer cleanup upgrades the earlier inbox tables, backfills explicit source application identity before deleting the retired queue, and preserves existing row IDs, payloads, offsets, application order, group IDs, and pause state. An unconfirmed old publishing backlog fails the transaction before cleanup. The producer cleanup refuses unfinished handoff migration before removing obsolete columns. Cleanup is safe to repeat.

Existing canonical historical broker payloads remain in source records because retrying those events must preserve their content. The consumer database's existing physical name (`event_intake`) and volume are retained to preserve active data; its code is a consumer-only repository.

## Checks and tests

`npm run check` checks server/frontend types and architecture rules. `npm run build` also compiles both applications. Docker executes emitted JavaScript under `dist/server/`; the compiler and frontend build libraries are absent from runtime dependencies.

The AST checker enforces 250 lines per backend module, 150 per class, and 80 per function body, including callbacks. It rejects explicit `any`, suppression comments, forbidden dependency directions, and modules unreachable from the three entrypoints. These checks support meaningful responsibility boundaries rather than arbitrary file splitting. Its API is tied to the pinned TypeScript compiler.

Tests are grouped under `tests/unit`, `tests/integration`, and `tests/acceptance`. Unit tests cover worker acknowledgment/shutdown behavior, SSE handling, and scoped Kafka logging. PostgreSQL tests cover atomic save/rollback, retries, partial batches, duplicate delivery, gaps, offset safety, and data-preserving cleanup. The real Kafka exercise uses isolated source identities, schemas, topic, and group IDs.

`TEST_DATABASE_URL` is required by integration fixtures. Compose supplies a dedicated `demo_tests` database in a temporary `test-db` container, separate from application storage. Tests create and remove uniquely named schemas there. No test starts the retired database or authorization receiver.

```sh
make check-code
make test-unit
make test
make test-ordering
make test-messaging
```

The README lists host development settings and database connections. Tests execute compiled backend code, keeping test and deployment behavior aligned.

## Scaling boundaries

Direct publication removes a shared ingestion API and staging database. Each application publisher reuses a Kafka connection against its own outbox. The demo permits one publisher owner per application/schema and one consumer runtime owner per database/topic via advisory locks. It demonstrates independent groups, not multiple members balancing one group.

Production scale-out still needs safe ownership/sharding and connection-loss fencing, efficient batching, bounded retention/cleanup, durable operational controls, tenant authorization, permanent-failure handling, and gap/bootstrap policies. Monitor broker capacity, partition distribution, consumer lag, source backlog age, and database capacity.

A future SDK should expose versioned event contracts and transaction hooks rather than demo switches or database tables. An optional database adapter should participate in the application's own business transaction.
