import {kafka} from "../../dist/server/infrastructure/kafka/client.js";
import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
import { MessageRuntime } from "../../dist/server/delivery/runtime.js";
import { createIntakeApp } from "../../dist/server/intake/http/app.js";
import { IntakeClient, demoRequest } from "../../dist/server/producer/intake-client.js";
import { createPlaygroundApp } from "../../dist/server/playground/http/app.js";
import { importLegacy } from "../../dist/server/intake/migration/import.js";

const key = "central-intake-test-key";
let store, legacy, runtime, servers, web, client;
async function listen(app) {
  const server = app.listen(0, "127.0.0.1");
  servers.push(server);
  await once(server, "listening");
  return `http://127.0.0.1:${server.address().port}`;
}
beforeEach(async () => {
  servers = [];
  store = await new MessageStore({
    schema: `central_${randomUUID().replaceAll("-", "")}`,
  }).init();
  await store.setProducer(false);
  runtime = new MessageRuntime(store,{clientFactory:kafka});
  const baseUrl = await listen(createIntakeApp({runtime,store}, { apiKey: key }));
  client = new IntakeClient({ baseUrl, apiKey: key });
});
afterEach(async () => {
  web?.close();
  web = null;
  for (const server of servers) {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
  await runtime?.stop();
  for (const database of [legacy, store])
    if (database) {
      await database.pool.query(`DROP SCHEMA "${database.schema}" CASCADE`);
      await database.close();
    }
  legacy = null;
});

test("central intake acknowledges only committed messages and concurrent HTTP retries save one batch", async () => {
  const request = demoRequest(100);
  const results = await Promise.all(
    Array.from({ length: 4 }, () => client.submit(request)),
  );
  assert.equal(
    results.reduce((sum, result) => sum + result.newly_saved, 0),
    100,
  );
  assert.equal(results.filter((result) => result.duplicate).length, 3);
  const state = await client.snapshot();
  assert.deepEqual(state.counts, { created: 100, sent: 0, queued: 100 });
  assert.equal(state.storage.owner, "event-intake");
  const reopened = await new MessageStore({ schema: store.schema }).init();
  try {
    assert.equal((await reopened.accept(request)).duplicate, true);
  } finally {
    await reopened.close();
  }
  assert.equal(
    (await store.pool.query("SELECT COUNT(*)::int AS n FROM intake_requests"))
      .rows[0].n,
    1,
  );
});

test("conflicting requests and event IDs are rejected; a failed batch leaves no partially accepted messages", async () => {
  const original = demoRequest(1);
  await client.submit(original);
  await assert.rejects(
    client.submit({
      ...original,
      messages: [{ ...original.messages[0], text: "replacement" }],
    }),
    (error) => error.status === 409,
  );
  const conflicting = {
    ...demoRequest(1),
    messages: [
      {
        ...original.messages[0],
        id: randomUUID(),
        version: "2",
        text: "new row that must roll back",
      },
      { ...original.messages[0], text: "replacement" },
    ],
  };
  await assert.rejects(
    client.submit(conflicting),
    (error) => error.status === 409,
  );
  assert.equal((await store.snapshot()).counts.created, 1);
  assert.equal(
    (await store.pool.query("SELECT COUNT(*)::int AS n FROM intake_requests"))
      .rows[0].n,
    1,
  );
});

test("multiple sending apps share storage while request IDs remain scoped to the application", async () => {
  const a = demoRequest(1);
  const b = {
    ...demoRequest(1),
    application_id: "another-app",
    request_id: a.request_id,
  };
  await client.submit(a);
  await client.submit(b);
  const state = await client.snapshot();
  assert.equal(state.counts.created, 2);
  assert.deepEqual(
    new Set(state.messages.map((message) => message.application_id)),
    new Set(["demo-producer", "another-app"]),
  );
  await assert.rejects(
    client.submit({
      ...demoRequest(1),
      application_id: "another-app",
      messages: a.messages,
    }),
    (error) => error.status === 409,
  );
});

test("a real central database write failure returns no acceptance and does not reserve the retry ID", async () => {
  await store.pool.query(
    `CREATE FUNCTION reject_intake() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'simulated storage failure'; END $$`,
  );
  await store.pool.query(
    "CREATE TRIGGER reject_intake BEFORE INSERT ON playground_messages FOR EACH ROW EXECUTE FUNCTION reject_intake()",
  );
  const request = demoRequest(1);
  await assert.rejects(client.submit(request), (error) => error.status === 503);
  assert.equal(
    (await store.pool.query("SELECT COUNT(*)::int AS n FROM intake_requests"))
      .rows[0].n,
    0,
  );
  await store.pool.query("DROP TRIGGER reject_intake ON playground_messages");
  assert.equal((await client.submit(request)).newly_saved, 1);
});

test("the database-free web app uses actual HTTP intake and stays available when intake stops", async () => {
  web = createPlaygroundApp(client);
  const base = await listen(web.app);
  const post = (count, origin) =>
    fetch(`${base}/api/messages`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...(origin ? { Origin: origin } : {}),
      },
      body: JSON.stringify({ count }),
    });
  let response = await post(1);
  assert.equal(response.status, 201);
  assert.equal((await response.json()).saved, 1);
  assert.equal((await post(1, "https://untrusted.example")).status, 403);
  servers[0].closeAllConnections();
  await new Promise((resolve) => servers[0].close(resolve));
  response = await post(1);
  assert.equal(response.status, 503);
  const error = await response.json();
  assert.match(error.error, /unavailable/);
  assert.equal(error.saved, undefined);
  assert.equal((await store.snapshot()).counts.created, 1);
});

test("migration preserves the old queue, IDs, group settings, receipts, and sequence without deleting the source", async () => {
  legacy = await new MessageStore({
    schema: `legacy_${randomUUID().replaceAll("-", "")}`,
  }).init();
  await legacy.enqueue(1);
  const outgoing = await legacy.next();
  await legacy.sent(outgoing.event_id, { partition: 1, baseOffset: "77" });
  const [a] = await legacy.groups();
  await legacy.receive(a.group_id, {
    topic: legacy.topic,
    partition: 1,
    message: {
      key: Buffer.from(legacy.key(outgoing)),
      value: Buffer.from(JSON.stringify(legacy.payload(outgoing))),
      offset: "77",
    },
  });
  await legacy.enqueue(1);
  await legacy.setProducer(false);
  await legacy.setGroup(a.group_id, false);
  const result = await importLegacy(store, {
    connectionString: process.env.DATABASE_URL,
    schema: legacy.schema,
  });
  assert.deepEqual(result, { messages: 2, received: 1 });
  const state = await store.snapshot();
  assert.deepEqual(state.counts, { created: 2, sent: 1, queued: 1 });
  assert.equal(state.producer_enabled, false);
  assert.equal(state.groups[0].enabled, false);
  assert.equal(state.groups[0].messages[0].payload.id, outgoing.event_id);
  assert.equal((await legacy.snapshot()).counts.created, 2);
  await store.enqueue(1);
  assert.equal((await store.snapshot()).messages[0].sequence, "3");
  assert.deepEqual(
    await importLegacy(store, {
      connectionString: process.env.DATABASE_URL,
      schema: legacy.schema,
    }),
    { skipped: true },
  );
  assert.equal((await store.snapshot()).counts.created, 3);
});

test("migration refuses an actively changing legacy queue", async () => {
  legacy = await new MessageStore({
    schema: `legacy_${randomUUID().replaceAll("-", "")}`,
  }).init();
  await legacy.claimWorkers();
  await assert.rejects(
    importLegacy(store, {
      connectionString: process.env.DATABASE_URL,
      schema: legacy.schema,
    }),
    /Stop the old browser worker/,
  );
  assert.equal(
    (await store.pool.query("SELECT COUNT(*)::int AS n FROM intake_imports"))
      .rows[0].n,
    0,
  );
});
