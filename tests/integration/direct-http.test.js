import { test } from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { directFixture } from "../helpers/direct-fixture.js";
import { createPlaygroundApp } from "../../dist/server/playground/http/app.js";
import { createConsumerApp } from "../../dist/server/consumer/http/app.js";
import { ConsumerClient } from "../../dist/server/consumer/client.js";
import { consumerSnapshot } from "../../dist/server/consumer/postgres/snapshot.js";

const f = directFixture();
async function listen(t, app) {
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((r) => server.close(r));
  });
  return `http://127.0.0.1:${server.address().port}`;
}
test("producer saves and publishes when consumer monitoring and its database are unavailable", async (t) => {
  const unavailable = {
    snapshot: async () => {
      throw new Error("consumer database down");
    },
    setGroup: async () => {
      throw new Error("consumer offline");
    },
  };
  const web = createPlaygroundApp({
    store: f.local,
    sender: f.publisher,
    consumers: unavailable,
  });
  const base = await listen(t, web.app);
  t.after(() => web.close());
  const response = await fetch(`${base}/api/messages`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ count: 1 }),
  });
  assert.equal(response.status, 201);
  await f.publisher.pump();
  const state = await (await fetch(`${base}/api/state`)).json();
  assert.equal(state.consumer.available, false);
  assert.equal(state.storage.mode, "direct-kafka");
  assert.deepEqual(state.counts, { created: 1, sent: 1, queued: 0 });
  assert.equal(state.messages[0].stage, "sent");
  assert.equal(state.central, undefined);
  assert.equal(
    (
      await fetch(`${base}/api/central-producer`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: "{}",
      })
    ).status,
    404,
  );
});
test("consumer HTTP service exposes only authenticated monitoring and controls, with no ingestion or publisher routes", async (t) => {
  const monitor = {
    snapshot: () => consumerSnapshot(f.inbox),
    setGroup: (id, on) => f.inbox.setGroup(id, on),
  };
  const base = await listen(t, createConsumerApp(monitor, "control-test-key"));
  const client = new ConsumerClient(base, "control-test-key");
  assert.equal((await fetch(`${base}/api/state`)).status, 401);
  const initial = await client.snapshot();
  assert.equal(initial.groups.length, 2);
  await client.setGroup(initial.groups[0].group_id, false);
  assert.equal((await client.snapshot()).groups[0].enabled, false);
  for (const route of ["/v1/events", "/v1/legacy-events", "/api/producer"]) {
    const response = await fetch(`${base}${route}`, {
      method: "POST",
      headers: {
        "x-demo-control-key": "control-test-key",
        "Content-Type": "application/json",
      },
      body: "{}",
    });
    assert.equal(response.status, 404);
  }
});

test("progress compares only this source application, so other applications cannot hide its consumer backlog", async (t) => {
  const { orderingKey } = await import(
    "../../dist/server/messaging/ordering.js"
  );
  const other = {
    id: "33333333-3333-4333-8333-333333333333",
    number: "1",
    text: "Other source",
    created_at: new Date().toISOString(),
    application_id: "other-app",
    tenant_id: "customer",
    encounter_id: "other",
    version: "1",
  };
  const [group] = await f.inbox.groups();
  await f.inbox.receive(group.group_id, {
    topic: f.inbox.topic,
    partition: 0,
    message: {
      offset: "0",
      key: Buffer.from(orderingKey(other.application_id, other)),
      value: Buffer.from(JSON.stringify(other)),
    },
  });
  const consumers = {
    snapshot: () => consumerSnapshot(f.inbox),
    setGroup: async () => {},
  };
  const web = createPlaygroundApp({
    store: f.local,
    sender: f.publisher,
    consumers,
  });
  t.after(() => web.close());
  const base = await listen(t, web.app);
  await f.local.enqueue(1);
  await f.publisher.pump();
  let state = await (await fetch(`${base}/api/state`)).json();
  assert.equal(state.groups[0].received, 0);
  assert.equal(state.groups[0].waiting, 1);
  assert.equal(state.groups[0].messages.length, 0);
  const packet = f.packets[0];
  await f.inbox.receive(group.group_id, {
    topic: packet.topic,
    partition: 0,
    message: {
      offset: "1",
      key: Buffer.from(packet.messages[0].key),
      value: Buffer.from(packet.messages[0].value),
    },
  });
  state = await (await fetch(`${base}/api/state`)).json();
  assert.equal(state.groups[0].received, 1);
  assert.equal(state.groups[0].waiting, 0);
  assert.equal(state.groups[0].messages.length, 1);
});
