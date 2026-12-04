import { test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { OutboxPublisher } from "../../dist/server/producer/outbox-publisher.js";
import { SnapshotFeed } from "../../dist/server/infrastructure/http/snapshot-feed.js";
import { SseChannel } from "../../dist/server/infrastructure/http/sse.js";
function deferred() {
  let resolve;
  const promise = new Promise((r) => {
    resolve = r;
  });
  return { promise, resolve };
}
function outbox() {
  let pending = true,
    due = true;
  const calls = [];
  return {
    calls,
    topic: "demo-messages",
    releaseSender: () => calls.push("released"),
    enabled: async () => true,
    setEnabled: async () => {},
    resetPublicationRetries: async () => {},
    nextPublication: async () =>
      pending && due
        ? {
            event_id: "20000000-0000-4000-8000-000000000001",
            application_id: "example",
            sequence: "1",
            body: "one",
            created_at: "2026-10-01T00:00:00Z",
            ordering_key: null,
            broker_payload: null,
          }
        : null,
    publicationAttempt: async () => calls.push("attempt"),
    published: async () => {
      calls.push("published");
      pending = false;
    },
    publicationFailed: async () => {
      calls.push("failed");
      due = false;
    },
  };
}
const ack = [{ topicName: "demo-messages", partition: 0, baseOffset: "1" }];
function publisher(store, send) {
  return new OutboxPublisher(store, () => ({
    producer: () => ({
      connect: async () => {},
      send,
      disconnect: async () => store.calls.push("disconnected"),
    }),
  }));
}
test("publisher waits for a real broker acknowledgment before recording publication", async () => {
  const store = outbox(),
    entered = deferred(),
    reply = deferred();
  const worker = publisher(store, async () => {
    entered.resolve();
    return reply.promise;
  });
  const pumping = worker.pump();
  await entered.promise;
  assert.deepEqual(store.calls, ["attempt"]);
  reply.resolve(ack);
  await pumping;
  assert.deepEqual(store.calls, ["attempt", "published"]);
  await worker.stop();
});
test("stopping the publisher drains an in-flight send and acknowledgment before disconnecting and releasing ownership", async () => {
  const store = outbox(),
    entered = deferred(),
    reply = deferred();
  const worker = publisher(store, async () => {
    entered.resolve();
    return reply.promise;
  });
  const pumping = worker.pump();
  await entered.promise;
  const stopping = worker.stop();
  assert(!store.calls.includes("released"));
  reply.resolve(ack);
  await Promise.all([pumping, stopping]);
  assert.deepEqual(store.calls, [
    "attempt",
    "published",
    "disconnected",
    "released",
  ]);
});
test("concurrent status requests share one read and recover monotonically after a failed refresh", async (t) => {
  const gate = deferred();
  let loads = 0,
    fail = false;
  const feed = new SnapshotFeed(
    async () => {
      loads++;
      if (fail) throw new Error("storage unavailable");
      await gate.promise;
      return { saved: loads };
    },
    (value, revision) => ({ ...value, revision }),
    600000,
    "unavailable",
  );
  t.after(() => feed.close());
  const first = feed.read(),
    second = feed.read();
  assert.equal(first, second);
  assert.equal(loads, 1);
  gate.resolve();
  assert.deepEqual(await first, { saved: 1, revision: 1 });
  fail = true;
  await assert.rejects(feed.read(), /storage unavailable/);
  fail = false;
  assert.deepEqual(await feed.read(), { saved: 3, revision: 2 });
});

test("a slow browser is disconnected without preventing other browsers from receiving state", () => {
  const channel = new SseChannel();
  const response = (length) => ({
    writableLength: length,
    writes: [],
    ended: false,
    set() {},
    flushHeaders() {},
    write(value) {
      this.writes.push(value);
    },
    end() {
      this.ended = true;
    },
  });
  const slow = response(1_000_001),
    healthy = response(0);
  channel.connect(new EventEmitter(), slow);
  channel.connect(new EventEmitter(), healthy);
  channel.emit("state", { version: "2" });
  assert.equal(slow.ended, true);
  assert.equal(slow.writes.length, 0);
  assert.equal(healthy.writes.length, 1);
  assert.match(healthy.writes[0], /"version":"2"/);
  channel.close();
  assert.equal(healthy.ended, true);
});

test("repository options honor explicit pool overrides while producer schema stays independent", async (t) => {
  const { AppStore } = await import(
    "../../dist/server/producer/postgres/store.js"
  );
  const { ConsumerStore } = await import(
    "../../dist/server/consumer/postgres/store.js"
  );
  const previous = process.env.DB_SCHEMA;
  process.env.DB_SCHEMA = "test_default";
  const source = new AppStore({
    connectionString: "postgresql://localhost/unused",
    max: 3,
  });
  const inbox = new ConsumerStore({
    connectionString: "postgresql://localhost/unused",
    schema: "custom_consumer",
    max: 2,
  });
  t.after(async () => {
    if (previous === undefined) delete process.env.DB_SCHEMA;
    else process.env.DB_SCHEMA = previous;
    await source.close();
    await inbox.close();
  });
  assert.equal(source.schema, "public");
  assert.equal(source.pool.options.max, 3);
  assert.equal(inbox.schema, "custom_consumer");
  assert.equal(inbox.pool.options.max, 2);
});
