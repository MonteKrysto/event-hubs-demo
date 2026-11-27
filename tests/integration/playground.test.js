import {kafka} from "../../dist/server/infrastructure/kafka/client.js";
import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
import { MessageRuntime } from "../../dist/server/delivery/runtime.js";
import { createIntakeApp } from "../../dist/server/intake/http/app.js";
import { demoRequest } from "../../dist/server/producer/intake-client.js";

let store, runtime, server;
beforeEach(async () => {
  store = await new MessageStore({
    schema: `playground_${randomUUID().replaceAll("-", "")}`,
  }).init();
});
afterEach(async () => {
  if (server) {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    server = null;
  }
  await runtime?.stop();
  runtime = null;
  if (store) {
    await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
    await store.close();
  }
});

test("the application durably saves 100 messages while the producer is off, including after a new store opens", async () => {
  await store.setProducer(false);
  assert.deepEqual(await store.enqueue(100), { saved: 100 });
  const reopened = await new MessageStore({ schema: store.schema }).init();
  try {
    const state = await reopened.snapshot();
    assert.equal(state.producer_enabled, false);
    assert.deepEqual(state.counts, { created: 100, queued: 100, sent: 0 });
    assert.equal(
      new Set(state.messages.map((message) => message.event_id)).size,
      100,
    );
  } finally {
    await reopened.close();
  }
});

test("a partially inserted batch rolls back rather than accepting part of the 100", async () => {
  await store.pool
    .query(`CREATE FUNCTION reject_third_message() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF (SELECT count(*) FROM playground_messages) >= 2 THEN RAISE EXCEPTION 'simulated database failure'; END IF; RETURN NEW; END $$`);
  await store.pool.query(
    "CREATE TRIGGER reject_third BEFORE INSERT ON playground_messages FOR EACH ROW EXECUTE FUNCTION reject_third_message()",
  );
  await assert.rejects(store.enqueue(100), /simulated database failure/);
  assert.equal((await store.snapshot()).counts.created, 0);
});

test("real send failures stay pending and retry with the original message ID and payload", async () => {
  const seen = [];
  let fail = true;
  const clientFactory = () => ({
    producer: () => ({
      connect: async () => {},
      disconnect: async () => {},
      send: async (request) => {
        seen.push(JSON.parse(request.messages[0].value));
        if (fail) throw new Error("simulated broker outage");
        return [{ partition: 1, baseOffset: "9007199254740993" }];
      },
    }),
  });
  runtime = new MessageRuntime(store, { clientFactory });
  await store.enqueue(1);
  await runtime.pump();
  let state = await store.snapshot();
  assert.equal(state.counts.queued, 1);
  assert.match(state.messages[0].last_error, /broker outage/);
  await runtime.pump();
  assert.equal(seen.length, 1, "backoff prevents immediate hot retries");
  fail = false;
  await runtime.setProducer(true);
  await runtime.pump();
  state = await store.snapshot();
  assert.equal(state.counts.sent, 1);
  assert.deepEqual(seen[0], seen[1]);
  assert.equal(state.messages[0].kafka_offset, "9007199254740993");
  assert.equal(state.messages[0].last_error, null);
});

test("each group saves its own copy; a redelivery within the same group is harmless", async () => {
  await store.enqueue(1);
  const outgoing = await store.next();
  const payload = store.payload(outgoing);
  const input = {
    topic: store.topic,
    partition: 0,
    message: {
      value: Buffer.from(JSON.stringify(payload)),
      key: Buffer.from(store.key(outgoing)),
      offset: "0",
    },
  };
  const [a, b] = await store.groups();
  await store.receive(a.group_id, input);
  await store.receive(a.group_id, input);
  await store.receive(b.group_id, input);
  const state = await store.snapshot();
  assert.deepEqual(
    state.groups.map((group) => group.received),
    [1, 1],
  );
  assert.equal(
    state.groups[0].messages[0].payload.id,
    state.groups[1].messages[0].payload.id,
  );
  input.message.value = Buffer.from(
    JSON.stringify({ ...payload, text: "conflicting replacement" }),
  );
  await assert.rejects(store.receive(a.group_id, input), /different content/);
});

test("paused groups and their reading history survive a database reconnect", async () => {
  const [a, b] = await store.groups();
  await store.setGroup(a.group_id, false);
  const reopened = await new MessageStore({ schema: store.schema }).init();
  try {
    assert.deepEqual(
      (await reopened.groups()).map((group) => group.enabled),
      [false, true],
    );
  } finally {
    await reopened.close();
  }
  await assert.rejects(store.setGroup("missing", false), /Unknown/);
  await assert.rejects(store.setProducer("false"), /true or false/);
  await assert.rejects(store.enqueue(100000), /1 or 100/);
});

test("only one runtime can own the outbox for the same database and topic", async () => {
  await store.claimWorkers();
  const another = new MessageStore({ schema: store.schema });
  try {
    await assert.rejects(another.claimWorkers(), /already owns/);
  } finally {
    await another.close();
  }
});

test("central HTTP acceptance is independent of Kafka, validates inputs, and requires the intake key", async () => {
  await store.setProducer(false);
  runtime = new MessageRuntime(store,{clientFactory:kafka});
  const app = createIntakeApp({runtime,store}, { apiKey: "test-intake-key" });
  server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const base = `http://127.0.0.1:${server.address().port}`;
  const post = (body, key = "test-intake-key") =>
    fetch(`${base}/v1/events`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-intake-api-key": key,
      },
      body: JSON.stringify(body),
    });
  const response = await post(demoRequest(100));
  assert.equal(response.status, 202);
  assert.equal((await response.json()).accepted, 100);
  assert.equal((await post({ messages: [] })).status, 400);
  assert.equal((await post(demoRequest(1), "wrong")).status, 401);
  const state = await (
    await fetch(`${base}/api/state`, {
      headers: { "x-intake-api-key": "test-intake-key" },
    })
  ).json();
  assert.equal(state.counts.queued, 100);
  assert.equal(state.counts.sent, 0);
});

test("the consumer commits a 64-bit offset only after saving; database failure leaves it uncommitted", async () => {
  await store.enqueue(1);
  const outgoing = await store.next();
  const [a] = await store.groups();
  const order = [];
  let options;
  const client = {
    events: { GROUP_JOIN: "join", CRASH: "crash" },
    on: () => {},
    connect: async () => {},
    subscribe: async () => {},
    run: async (input) => {
      options = input;
    },
    commitOffsets: async (offsets) => {
      order.push(["commit", offsets[0].offset]);
    },
    stop: async () => {},
    disconnect: async () => {},
  };
  runtime = new MessageRuntime(store, {
    clientFactory: () => ({ consumer: () => client }),
  });
  const state = { ...a, client: null };
  runtime.groups.set(a.group_id, state);
  await runtime.connectGroup(state);
  const originalReceive = store.receive.bind(store);
  store.receive = async (...args) => {
    await originalReceive(...args);
    order.push(["saved"]);
  };
  const batch = {
    batch: {
      topic: store.topic,
      partition: 0,
      messages: [
        {
          offset: "9007199254740993",
          key: Buffer.from(store.key(outgoing)),
          value: Buffer.from(JSON.stringify(store.payload(outgoing))),
        },
      ],
    },
    isRunning: () => true,
    isStale: () => false,
    resolveOffset: () => {},
    heartbeat: async () => {},
  };
  await options.eachBatch(batch);
  assert.deepEqual(order, [["saved"], ["commit", "9007199254740994"]]);
  order.length = 0;
  store.receive = async () => {
    throw new Error("database unavailable");
  };
  await assert.rejects(options.eachBatch(batch), /database unavailable/);
  assert.equal(order.length, 0);
});
