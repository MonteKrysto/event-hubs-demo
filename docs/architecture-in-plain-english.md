# The messaging demo in plain English

This application shows how one application can create updates and other applications can receive them, even when a sender or reader is temporarily unavailable.

The current version publishes **directly from the application to Event Hubs using Kafka**. The application keeps its own transactional outbox. There is no central intake API or staging database between that outbox and Event Hubs.

For a guided reading of the actual functions, open [Follow Send 1 message through the code](send-one-message-code-walkthrough.md). This overview explains what those pieces accomplish.

## The message journey

```text
You click Send 1 message
          |
          v
Application saves its update, version, and outgoing work together
          |
          v
Application's background publisher reads its local outbox
          |
          | Kafka protocol
          v
       Event Hubs
          |
          +---------------------------+
          v                           v
    Consumer Group A            Consumer Group B
          |                           |
          v                           v
    Save and process            Save and process
    for Group A                 for Group B
```

An **outbox** is a saved to-do list of events needing delivery. A **transaction** means the application update and its outgoing event save together or neither does. This avoids a crash leaving a saved update without a saved delivery obligation.

For example, “Update 1 for Encounter 1001” gets a unique message ID and encounter version 1. The application saves that information before promising the button click succeeded. Its publisher sends the saved event to Event Hubs later, potentially almost immediately.

## What the pieces do

| Piece | In everyday language | Its role |
| --- | --- | --- |
| React frontend | The screen | Ask for new updates and display saved progress |
| Producer backend | The application behind the left pane | Save updates and publish its outbox directly |
| Producer PostgreSQL database | The application's lasting records | Keep updates, outgoing work, versions, and broker acknowledgments |
| Event Hubs | A shared event service | Accept events and make them available to independent readers |
| Kafka protocol | The communication rules | Let the backend send and read through Event Hubs' Kafka endpoint |
| KafkaJS | The Node library handling those conversations | Manage Kafka connections, sends, and consumer callbacks |
| Consumer backend | The program behind the right pane | Read as two independent groups and save their work |
| Consumer PostgreSQL database | Each demo group's saved results | Keep incoming events and processing progress, separated by group ID |

Microsoft's local Event Hubs emulator supplies the event service. Azurite provides storage services used internally by that emulator. Docker Compose runs these pieces in containers. The default topic—the named destination for messages—is `demo-messages`, with two partitions. A partition is one ordered lane within the topic.

Both screen panes belong to one React frontend. Group A and Group B are real Kafka consumer groups running in one consumer process. Their inbox records share a database in this demo. Separate production applications could own their own consumer databases.

## Three different confirmations

| What you see | What it confirms |
| --- | --- |
| Saved locally | The application database committed the update and local outbox |
| Sent to Event Hubs | Event Hubs acknowledged it and that reply was recorded locally |
| Processed by Group A | Group A saved and applied it in encounter version order |

These happen at different times. A send can be complete while a consumer is paused. A local save can be complete while Kafka is unavailable.

## What happens after clicking Send 1 message

1. **The browser asks to save one update.** In [web/src/Playground.tsx](../web/src/Playground.tsx), the button calls `action()`, which sends an HTTP request to the application's `/api/messages` route. This request carries the selected encounter, count, and a request ID.
2. **The application creates and saves the event.** [src/playground/http/routes.ts](../src/playground/http/routes.ts) calls the local store. [src/producer/postgres/save-messages.ts](../src/producer/postgres/save-messages.ts) creates the event ID, allocates the next encounter version, and saves the business record and outbox together. The HTTP reply confirms this local save.
3. **The application's publisher sends directly to Event Hubs.** [src/producer/outbox-publisher.ts](../src/producer/outbox-publisher.ts) checks pending events in the background. It sends each eligible event using KafkaJS. [src/producer/postgres/publication.ts](../src/producer/postgres/publication.ts) records attempts, broker acknowledgments, and retry timing.
4. **Each group reads independently.** [src/delivery/consumers.ts](../src/delivery/consumers.ts) connects Group A and Group B to the topic. Event Hubs keeps each group's reading position separately.
5. **The consumer saves before moving its bookmark.** [src/delivery/batch.ts](../src/delivery/batch.ts) calls the inbox code in [src/consumer/postgres/inbox.ts](../src/consumer/postgres/inbox.ts), then commits its Kafka offset after the database transaction succeeds.
6. **The screen gets a refreshed view.** [src/playground/snapshot.ts](../src/playground/snapshot.ts) combines local publication information with observed consumer progress and sends refreshed state to React through SSE.

The **request ID** identifies the button's save request. A matching retry can return the existing save. The **event ID** identifies the individual message through delivery and consumer duplicate checks. The **encounter version** identifies its business order. The **Kafka offset** identifies its position within a broker partition. Those values serve different purposes.

## The screen update path is separate

The browser receives updates using **server-sent events**, or **SSE**, from `/api/stream`. It does not connect to Kafka.

The producer backend reads its own database, then asks the consumer's monitoring API for its saved progress. Every 500 milliseconds, the snapshot feed refreshes that view and sends it to the browser. [src/infrastructure/http/snapshot-feed.ts](../src/infrastructure/http/snapshot-feed.ts) handles that feed.

The consumer HTTP API supports observation and group pause controls only. It has no event-submission route. If it or its database goes down, the producer can continue saving and publishing directly to Event Hubs. The screen labels consumer information unavailable or stale until it can refresh again. The screen shows counts and recent consumer results for this source application. Its waiting count compares source publication totals with that application's observed group results; it is a demo estimate rather than a direct Kafka lag measurement.

## What waits during a pause or failure

| Situation | Where the work waits | What continues it |
| --- | --- | --- |
| Producer switch off | Producer database, in the local outbox | Turn Producer on |
| Kafka temporarily unavailable | Producer database, in the local outbox | A successful retry after reconnection |
| Producer process restarts | Producer database, with saved per-event progress | Restart the process; enable it if paused |
| Group A off | Event Hubs, while messages remain retained | Group A resumes from its Kafka bookmark |
| Entire consumer service stopped | Event Hubs, while retained | Restart consumers; source publication can continue throughout |
| A consumer has version 3 but lacks version 2 | Its durable database inbox | Receive version 2 and apply the waiting sequence |

The Producer switch pauses the Kafka worker while the application's save API stays running. Stopping the whole application backend or its database prevents successful new saves. An already-running send can finish while a switch turns off.

A batch of 100 saves 100 event records and one immutable outgoing batch. Publication is tracked per event. After 40 confirmed sends and a restart, the remaining 60 can continue. If a broker reply was lost, some events may be sent again; they keep their IDs and payloads, and consumer duplicate checks avoid applying them again.

## Why ordering needs more than Kafka

Versions increase independently for each application, customer, and encounter. The source database allocates them in the same transaction as the save. Its publisher sends only the next version and records the published cursor after acknowledgment.

The stable encounter key routes its events to one Kafka partition while the partition count stays fixed. Consumers also apply only consecutive versions. This protects the business order even if an early event is saved in an inbox before its predecessor.

A gap for Encounter 1001 does not stop Encounter 1002. If a version never arrives, its encounter waits for repair. The demo does not silently skip it. Feeds show newest entries first; that display order is separate from processing order.

## The two active databases

The producer uses database `producer_app`, schema `public`, at `localhost:55434`. It holds `app_messages`, `app_outbox`, `app_streams`, and `app_settings`.

The consumer uses database `event_intake`, schema `public`, at `localhost:55433`. Its name is retained to preserve the existing database volume, but its job is consumer storage only. Its tables are `consumer_groups`, `consumer_inbox`, and `consumer_streams`.

The old `fiber` database and leftover `webtest_*` schema have been removed. Automated integration tests use a separate temporary database, `demo_tests`, on port 55435. They do not write to either application's data.

Startup schema updates preserve existing event payloads, group identities, and encounter progress while removing retired publishing tables. Backups from the cleanup are kept locally under `.local/backups/before-unused-cleanup/`. The README lists database inspection commands.

## What survives and what remains limited

Docker database volumes preserve the source outbox and consumer inboxes across normal container restarts. The local Event Hubs emulator loses its broker log when restarted. Consumer catch-up is bounded by broker retention, and the demo does not automatically republish every previously acknowledged event after broker data loss.

This is duplicate-safe processing with possible repeated delivery, not a guarantee that every event crosses the network only once. Backlog cleanup, multiple publisher ownership, tenant permissions, permanent-failure handling, history bootstrap, and production capacity still need deliberate designs. The [backend architecture guide](backend-architecture.md) covers these boundaries.

The current path does not implement Databricks, Lakebase, a production history API, or a published SDK.

## Try the flow

Run `make web` and open [the local demo](http://localhost:58080).

1. Send one update and watch the source acknowledgment and both groups' results.
2. Turn Producer off and send 100. Turn it on to drain the local outbox directly over Kafka.
3. Pause Group A and send again. Group B continues; A catches up when resumed.
4. Stop the consumer service with `make stop SERVICES=consumer`. Send a message: publication can still succeed. Run `make restart SERVICES=consumer` and watch catch-up.

At each step, ask: **Has the application saved it, has Event Hubs acknowledged it, and has this consumer processed it?** Those are the three boundaries the code makes visible.
