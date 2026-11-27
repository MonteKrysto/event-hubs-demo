import { test } from "node:test";
import assert from "node:assert/strict";
import { AppSender } from "../../dist/server/producer/outbox-sender.js";
import { SnapshotFeed } from "../../dist/server/infrastructure/http/snapshot-feed.js";
import { SseChannel } from "../../dist/server/infrastructure/http/sse.js";
import { EventEmitter } from "node:events";

const payload = {
  application_id: "example",
  request_id: "10000000-0000-4000-8000-000000000001",
  messages: [
    {
      id: "20000000-0000-4000-8000-000000000001",
      text: "one",
      tenant_id: "customer",
      encounter_id: "encounter",
      version: "1",
    },
  ],
};
const ack = {
  request_id: payload.request_id,
  accepted: 1,
  newly_saved: 1,
  duplicate: false,
  status: "accepted",
};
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
    claimSender: async () => {},
    releaseSender: () => calls.push("released"),
    enabled: async () => true,
    setEnabled: async () => {},
    next: async () =>
      pending && due
        ? {
            request_id: payload.request_id,
            ordering_key: "key",
            payload,
            message_count: 1,
          }
        : null,
    attempt: async () => calls.push("attempt"),
    handedOff: async () => {
      calls.push("handed off");
      pending = false;
    },
    failed: async () => {
      calls.push("failed");
      due = false;
    },
  };
}

test("a worker can be tested without PostgreSQL and never hands off before a matching durable acceptance", async () => {
  const store = outbox(),
    entered = deferred(),
    reply = deferred();
  const sender = new AppSender(store, {
    submit: async (request) => {
      assert.deepEqual(request, payload);
      entered.resolve();
      return reply.promise;
    },
  });
  const running = sender.pump();
  await entered.promise;
  assert.deepEqual(store.calls, ["attempt"]);
  reply.resolve(ack);
  await running;
  assert.deepEqual(store.calls, ["attempt", "handed off"]);
  await sender.stop();
});

test("a mismatched intake acknowledgment keeps local responsibility instead of reporting success", async () => {
  const store = outbox();
  const sender = new AppSender(store, {
    submit: async () => ({ ...ack, request_id: "another-request" }),
  });
  await sender.pump();
  assert.deepEqual(store.calls, ["attempt", "failed"]);
  assert.match(sender.status.error, /did not confirm/);
  await sender.stop();
});

test("stopping a sender waits for its in-flight save before releasing ownership", async () => {
  const store = outbox(),
    entered = deferred(),
    reply = deferred();
  const sender = new AppSender(store, {
    submit: async () => {
      entered.resolve();
      return reply.promise;
    },
  });
  const running = sender.pump();
  await entered.promise;
  const stopping = sender.stop();
  assert(!store.calls.includes("released"));
  reply.resolve(ack);
  await Promise.all([running, stopping]);
  assert.deepEqual(store.calls, ["attempt", "handed off", "released"]);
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

test("repository settings honor explicit overrides and keep the application schema independent", async (t) => {
  const { AppStore } = await import(
    "../../dist/server/producer/postgres/store.js"
  );
  const { History } = await import(
    "../../dist/server/authorization/postgres/history.js"
  );
  const previous = process.env.DB_SCHEMA;
  process.env.DB_SCHEMA = "history_default";
  const local = new AppStore({
    connectionString: "postgresql://localhost/unused",
    max: 3,
  });
  const history = new History({
    connectionString: "postgresql://localhost/unused",
    schema: "custom_history",
    max: 2,
  });
  t.after(async () => {
    if (previous === undefined) delete process.env.DB_SCHEMA;
    else process.env.DB_SCHEMA = previous;
    await local.close();
    await history.close();
  });
  assert.equal(local.schema, "public");
  assert.equal(local.pool.options.max, 3);
  assert.equal(history.schema, "custom_history");
  assert.equal(history.pool.options.max, 2);
});
