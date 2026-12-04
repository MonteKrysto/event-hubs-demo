# Follow Send 1 message through the code

Let's follow one click all the way through the current split-screen demo. Keep the project open beside this document. Each step tells you which file to open, what to find, and what that code does.

Assume the application's Kafka publisher and both consumers are on. We'll use Encounter 1001 and imagine its next version is 1. Your encounter may already have messages, so your next version can be higher. You do not need to reset anything.

The TypeScript excerpts below come from the source files. They show the relevant part of a function rather than its entire implementation. Example JSON uses illustrative IDs.

## Part 1 The button saves a message locally

### Step 1 Find the button you clicked

**File: [web/src/Playground.tsx](../web/src/Playground.tsx)**  
**Find: `Send 1 message`**

The button's `onClick` contains this call:

```tsx
action(
  "/api/messages",
  { count: 1 },
  "1 message saved in the application database and outbox.",
)
```

Read it as: “When someone clicks, run `action()`. Ask `/api/messages` to create one message.” The third argument supplies a success message; `action()` can replace it with a more specific version notice.

This is the active frontend file. [web/index.html](../web/index.html) loads it.

**Next: stay in `Playground.tsx` and find `async function action`.**

### Step 2 Add the encounter and send an HTTP request

**File: [web/src/Playground.tsx](../web/src/Playground.tsx)**  
**Find: `async function action`**

For message creation, `action()` adds the selected encounter and a request ID:

```tsx
body = {
  ...body,
  request_id: pendingSaves.current.get(pendingKey),
  encounter: { tenant_id: "demo-customer", encounter_id: encounterId },
};
```

The request ID identifies this save attempt. `pendingSaves` remembers it while the page is open, so an uncertain request can be retried with the same ID.

Then the browser sends the request:

```tsx
const response = await fetch(path, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});
```

`fetch()` makes the HTTP call. `JSON.stringify()` turns a JavaScript object into JSON text. `await` means this function waits for the result before continuing.

For our example, the request body looks like this:

```json
{
  "count": 1,
  "request_id": "11111111-1111-4111-8111-111111111111",
  "encounter": {
    "tenant_id": "demo-customer",
    "encounter_id": "encounter-1001"
  }
}
```

There is no event ID or final message text yet. The backend will create those.

**Next: cross from the browser into the application backend.**

### Step 3 The backend receives the button request

**File: [src/playground/http/routes.ts](../src/playground/http/routes.ts)**  
**Find: `app.post("/api/messages"`**

Express matches the browser's request to this route. The route checks the request body, then calls:

```ts
const result = await store.enqueue(
  countInput(body.count),
  optionalString(body.request_id),
  body.encounter === undefined ? undefined : encounter(body.encounter),
);
res.status(201).json(result);
```

`store` is the object that handles the application's database. `enqueue()` means “save these messages and put their delivery work on the outgoing list.”

The `201` reply is sent after `enqueue()` finishes. We need to follow that call before deciding what this reply promises.

**Next: open the application's database object.**

### Step 4 The store passes the work to the save function

**File: [src/producer/postgres/store.ts](../src/producer/postgres/store.ts)**  
**Find: `enqueue(` inside `AppStore`**

The important line is:

```ts
return enqueue(this, count, requestId, identity);
```

This method is a small doorway into the database code. It passes itself, the requested count, request ID, and encounter to the separate `enqueue()` function imported from `save-messages.ts`.

`this` means the current `AppStore` object. That object holds the database connection and the application ID, normally `demo-producer`.

**Next: follow the imported `enqueue()` function.**

### Step 5 Build the message and assign its version

**File: [src/producer/postgres/save-messages.ts](../src/producer/postgres/save-messages.ts)**  
**Find: `export async function enqueue`**

This is where the actual message is prepared. The function checks the request ID and count, identifies the encounter, and builds the messages inside the save transaction. Find:

```ts
id: randomUUID(),
```

That creates a unique ID for each message. The **request ID** identifies the save operation; the **message ID** identifies the individual event. They have different jobs, even when the request contains only one message.

In this same file, the code enters `store.transaction()`. It first checks whether this request was already saved. A matching retry returns the earlier result instead of allocating another version or saving another event.

For a new request, `allocateVersions()` advances the encounter's saved counter. Then this code sets the final encounter, version, and text:

```ts
payload.messages = Array.from({ length: count }, (_, index) => ({
  id: randomUUID(),
  ...target,
  version: String(first + BigInt(index)),
  text: `Update ${first + BigInt(index)} for ${target.encounter_id}`,
}));
```

`Array.from()` builds the list of messages. With a count of 1, it runs once. `...target` copies the selected encounter fields into the new object.

The first version comes from the database counter. It is not always 1. `BigInt` handles whole numbers large enough for our version sequence, and `String()` turns the version into JSON-friendly text.

For our first-update example, the outgoing batch now looks like this:

```json
{
  "application_id": "demo-producer",
  "request_id": "11111111-1111-4111-8111-111111111111",
  "messages": [
    {
      "id": "22222222-2222-4222-8222-222222222222",
      "text": "Update 1 for encounter-1001",
      "tenant_id": "demo-customer",
      "encounter_id": "encounter-1001",
      "version": "1"
    }
  ]
}
```

**Next: stay in this file and find `saveRecords()`.**

### Step 6 Save the record and outgoing batch together

**File: [src/producer/postgres/save-messages.ts](../src/producer/postgres/save-messages.ts)**  
**Find: `allocateVersions` and `saveRecords`**

These helpers write to the application database:

| Table | What our click saves |
| --- | --- |
| `app_streams` | The encounter's latest assigned version becomes 1 |
| `app_outbox` | The outgoing batch, including the message ID and full payload |
| `app_messages` | The application record for this update |

The outbox is a saved list of work still needing delivery. The table definitions are in [db/app-outbox.sql](../db/app-outbox.sql).

These changes happen in one transaction. To see what that means in code, open [src/infrastructure/postgres/database.ts](../src/infrastructure/postgres/database.ts) and find `transaction()`:

```ts
await client.query("BEGIN");
const result = await work(client);
await client.query("COMMIT");
return result;
```

`BEGIN` starts a transaction. `work(client)` performs the save operations. `COMMIT` makes them succeed together. If an operation fails, the catch block runs `ROLLBACK`, undoing the transaction.

Now the call returns through `AppStore.enqueue()` to the route in step 3. The browser receives a result such as:

```json
{
  "saved": 1,
  "request_id": "11111111-1111-4111-8111-111111111111",
  "duplicate": false,
  "first_version": "1",
  "last_version": "1"
}
```

`action()` uses this result to show the saved-version notice.

**This completes the button's save request. The next steps run in the background.** They can progress very quickly and overlap with the browser receiving its reply. “Saved” confirms the application database save; it does not promise that every later step has finished.

## Part 2 The local outbox publishes directly over Kafka

### Step 7 The already-running publisher checks for saved work

**File: [src/producer/outbox-publisher.ts](../src/producer/outbox-publisher.ts)**  
**Find: `start()`, `pump()`, then `deliver()`**

`OutboxPublisher` is created at application startup, before you click. It checks for work on a 300-millisecond timer. `pump()` prevents overlapping publication loops in this process.

`deliver()` first checks the saved Producer switch. When off, it leaves pending events in the local database. When on, it asks for work:

```ts
const message = await this.store.nextPublication();
```

This is still the application's own store. The publisher does not hand messages to another API.

**Next: follow `nextPublication()` into its database query.**

### Step 8 Select the next event for its encounter

**File: [src/producer/postgres/publication.ts](../src/producer/postgres/publication.ts)**  
**Find: `nextPublication()`**

The query reads `app_messages`, joins its immutable `app_outbox` batch, and checks `app_streams`. It selects an event that has no `sent_at`, is due for an attempt, and is the next expected encounter version.

For our example, version 1 is selected because the published version is still 0. A later version waits behind a failed predecessor, while other encounters remain eligible.

The publisher calls `publicationAttempt()` to record an attempt before making the Kafka call. It handles events individually, so acknowledging 40 events from a 100-event batch does not require starting all 100 over after a restart.

**Next: return to `OutboxPublisher.deliver()` and find `this.client.send`.**

### Step 9 Build the Kafka message and send it to Event Hubs

**Files: [src/producer/outbox-publisher.ts](../src/producer/outbox-publisher.ts) and [src/producer/publication-message.ts](../src/producer/publication-message.ts)**

The send call is:

```ts
const acks = await this.client.send({
  topic: this.store.topic,
  acks: -1,
  messages: [
    {
      key: publicationKey(message),
      value: JSON.stringify(publicationPayload(message)),
    },
  ],
});
```

`this.client` is a KafkaJS producer. The application creates and reuses that connection. [src/infrastructure/kafka/client.ts](../src/infrastructure/kafka/client.ts) supplies its broker and authentication settings.

The topic is normally `demo-messages`. The key combines application, customer, and encounter so related updates use the same partition while the partition count remains fixed. The value is the event's JSON body.

`publicationPayload()` builds that body from the immutable message fields and source record metadata. It includes the message ID, number, creation time, text, application, customer, encounter, and version. Retries keep these values stable. Imported historical events use their saved canonical payload, preserving the content previously sent by the retired central publisher.

`acks: -1` requests the Kafka protocol's all-replicas acknowledgment mode. Our local emulator is still a development environment.

**This is the direct application-to-Event-Hubs Kafka call. No central intake API or publishing database is involved.**

### Step 10 Record Event Hubs' acknowledgment locally

**Files: [src/producer/outbox-publisher.ts](../src/producer/outbox-publisher.ts) and [src/producer/postgres/publication.ts](../src/producer/postgres/publication.ts)**  
**Find: the acknowledgment checks, then `published()`**

The publisher checks that Event Hubs returned one acknowledgment for the expected topic, with a valid partition and offset. It then calls:

```ts
await this.store.published(message.event_id, {
  partition: ack.partition,
  baseOffset: ack.baseOffset,
});
```

`published()` opens a local database transaction. It records the event's `sent_at`, partition, and Kafka offset, and advances the encounter's contiguous published version. When every event in the batch is acknowledged, it sets `app_outbox.published_at` too.

For this one-message batch, the source now reports one sent event and no pending events. The Kafka offset is a position in a partition; it is separate from version 1 for our encounter.

If Kafka fails, or the acknowledgment cannot be saved, the event remains pending and `publicationFailed()` schedules another attempt with backoff. A lost reply can cause a repeated send, so consumers still need duplicate protection.

**Next: Event Hubs makes the message available to both groups. There is no direct function call from publisher to consumer.**

## Part 3 Consumers save the event and the screen refreshes

### Step 11 KafkaJS calls each group's reader

**File: [src/delivery/consumers.ts](../src/delivery/consumers.ts)**  
**Find: `ConsumerGroups.connect()`**

```ts
await client.run({
  autoCommit: false,
  partitionsConsumedConcurrently: 2,
  eachBatchAutoResolve: false,
  eachBatch: (batch) =>
    applyBatch(this.store, client, state, this.stopping, batch),
});
```

`eachBatch` is the function KafkaJS calls when messages are available. We pass that work to `applyBatch()`.

The consumer process starts separate readers for `fiber-demo-messages-a` and `fiber-demo-messages-b`. Both subscribe to the same topic and maintain independent progress. Pausing one does not pause the other.

`autoCommit: false` means our code decides when to advance the Kafka bookmark, after saving incoming work.

**Next: follow `applyBatch()`.**

### Step 12 Save and process the event for that group

**Files: [src/delivery/batch.ts](../src/delivery/batch.ts) and [src/consumer/postgres/inbox.ts](../src/consumer/postgres/inbox.ts)**  
**Find: `applyBatch()`, then `receive()`**

For each event, the batch handler calls:

```ts
await store.receive(state.group_id, {
  topic: batch.topic,
  partition: batch.partition,
  message,
});
```

This store belongs to the **consumer**, not the producer. `ConsumerStore.receive()` delegates to the inbox rules in `consumer/postgres/inbox.ts`. It receives messages from Kafka and has no publishing or event-ingestion methods.

`receive()` validates the payload and key, then runs three helpers inside one database transaction:

| Helper | What it does |
| --- | --- |
| `lockStream()` | Read and protect this group's saved encounter progress |
| `saveIncoming()` | Save the event in `consumer_inbox`, recognizing matching duplicates |
| `applyContiguous()` | Process the next available versions in order and advance the encounter cursor |

Group A moves from version 0 to 1. Group B independently does the same. Their inbox records share the consumer database, distinguished by group ID. In this demo, processing means marking the update applied and advancing its version. A real consumer would include its business database changes in this transaction.

If a later version arrives early, it can be saved but waits for its missing predecessor before being applied. The consumer database is downstream of Kafka; it is never used to stage the producer's outgoing events.

**Next: return to `batch.ts` after `store.receive()` finishes.**

### Step 13 Advance the Kafka bookmark after saving

**File: [src/delivery/batch.ts](../src/delivery/batch.ts)**  
**Find: `client.commitOffsets`**

```ts
await client.commitOffsets([
  {
    topic: batch.topic,
    partition: batch.partition,
    offset: (BigInt(savedOffset) + 1n).toString(),
  },
]);
```

If the last saved offset is 20, the consumer commits 21: the next position to read. A batch can contain several messages; the commit follows its saved work.

A database failure prevents the commit. A stop after the database save but before this Kafka commit can cause redelivery; the inbox recognizes the event ID and avoids applying it again.

The Kafka bookmark tracks durable receipt. The saved encounter version tracks ordered application, which can wait behind a gap.

**Next: follow the separate screen-update path.**

### Step 14 Read the saved progress and update React

**Files: [src/playground/snapshot.ts](../src/playground/snapshot.ts), [src/infrastructure/http/snapshot-feed.ts](../src/infrastructure/http/snapshot-feed.ts), and [web/src/Playground.tsx](../web/src/Playground.tsx)**

`PlaygroundSnapshot.read()` reads the local publication state from `store.publicationSnapshot()`. Its queries live in [src/producer/postgres/publication-snapshot.ts](../src/producer/postgres/publication-snapshot.ts).

It also asks `ConsumerClient.snapshot()` for the consumer's saved progress. This uses the consumer monitor's `/api/state` endpoint. That HTTP API supplies observation and group pause controls only. A failed monitoring call labels consumer information unavailable or stale; it does not stop the producer from saving or publishing.

[src/playground/http/app.ts](../src/playground/http/app.ts) configures `SnapshotFeed` with a 500-millisecond refresh interval and exposes it at `/api/stream`. The feed sends refreshed state with:

```ts
this.channel.emit("state", this.latest);
```

Back in `Playground.tsx`, find:

```tsx
const stream = new EventSource("/api/stream");
```

The browser's `state` listener reads the JSON and calls:

```tsx
setState(next);
setConnection(true);
```

React redraws the counts, outgoing events, and selected group's processed results. This is server-sent events (SSE), not a browser Kafka connection. Refreshes happen throughout the journey, so you may see waiting states or the final result immediately.

## Where the workers were started

The click does not create the Kafka publisher or consumers. They were started with their backend processes.

[src/apps/producer.ts](../src/apps/producer.ts) creates the local `AppStore`, `OutboxPublisher`, consumer-monitor client, and web API. The important publication setup is:

```ts
const sender = new OutboxPublisher(store, kafka);
await sender.start();
```

[src/apps/consumer.ts](../src/apps/consumer.ts) creates the consumer store, `ConsumerRuntime`, and monitoring API. Its runtime starts the group readers. It creates no publisher and exposes no event-ingestion endpoint.

The source under `src/` is TypeScript. Docker runs compiled JavaScript under `dist/server/`. A `.js` import inside a `.ts` file refers to the compiled module.

## Three confirmations to recognize

| Confirmation | What has happened |
| --- | --- |
| Browser reports saved | Application record, version, and local outbox committed together |
| Producer reports sent | Event Hubs acknowledged the event and the source database recorded that reply |
| Consumer reports processed | That group's database transaction applied the event in encounter order |

There is no intermediate central-acceptance confirmation in this path. To watch the boundaries, turn Producer off before a click, inspect the local waiting event, then turn it on. You can separately pause either consumer to see its Kafka catch-up behavior.

For broader context, see [the architecture in plain English](architecture-in-plain-english.md).
