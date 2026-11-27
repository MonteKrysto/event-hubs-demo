import {kafka} from "../../dist/server/infrastructure/kafka/client.js";
import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import {AppSender} from "../../dist/server/producer/outbox-sender.js";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
import { MessageRuntime } from "../../dist/server/delivery/runtime.js";
import { createIntakeApp } from "../../dist/server/intake/http/app.js";
import { IntakeClient } from "../../dist/server/producer/intake-client.js";
import { createPlaygroundApp } from "../../dist/server/playground/http/app.js";

let local, central, sender, client, servers, web;
const key = "outbox-test-key";
async function listen(app) {
  const server = app.listen(0, "127.0.0.1");
  servers.push(server);
  await once(server, "listening");
  return `http://127.0.0.1:${server.address().port}`;
}
async function closeServer(server) {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
}
beforeEach(async () => {
  servers = [];
  local = await new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema: `source_${randomUUID().replaceAll("-", "")}`,
  }).init();
  central = await new MessageStore({
    schema: `target_${randomUUID().replaceAll("-", "")}`,
  }).init();
  await central.setProducer(false);
  const url = await listen(
    createIntakeApp({runtime:new MessageRuntime(central,{clientFactory:kafka}),store:central}, { apiKey: key }),
  );
  client = new IntakeClient({ baseUrl: url, apiKey: key });
  sender = new AppSender(local, client);
});
afterEach(async () => {
  web?.close();
  web = null;
  await sender?.stop();
  for (const server of servers) if (server.listening) await closeServer(server);
  for (const store of [local, central])
    if (store) {
      await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
      await store.close();
    }
});

test("business records and outbox commit together; a mid-batch failure rolls both back", async () => {
  await local.pool
    .query(`CREATE FUNCTION reject_second() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF (SELECT count(*) FROM app_messages) >= 1 THEN RAISE EXCEPTION 'simulated local write failure'; END IF; RETURN NEW; END $$`);
  await local.pool.query(
    "CREATE TRIGGER reject_second BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION reject_second()",
  );
  await assert.rejects(local.enqueue(100), /simulated local write failure/);
  assert.equal((await local.snapshot()).counts.created, 0);
  assert.equal(
    (await local.pool.query("SELECT COUNT(*)::int AS n FROM app_outbox"))
      .rows[0].n,
    0,
  );
});

test("concurrent retries of a local save create one business batch and one outbox entry", async () => {
  const id = randomUUID();
  const results = await Promise.all(
    Array.from({ length: 4 }, () => local.enqueue(100, id)),
  );
  assert.equal(results.filter((result) => !result.duplicate).length, 1);
  assert.equal((await local.snapshot()).counts.pending, 100);
  assert.equal(
    (await local.pool.query("SELECT COUNT(*)::int AS n FROM app_outbox"))
      .rows[0].n,
    1,
  );
  await assert.rejects(local.enqueue(1, id), (error) => error.status === 409);
  await assert.rejects(local.enqueue(100000), (error) => error.status === 400);
});

test("local HTTP acceptance survives unavailable intake and a database reconnect, with explicit stale central state", async () => {
  await closeServer(servers[0]);
  web = createPlaygroundApp(client, { localStore: local, sender });
  const base = await listen(web.app);
  const id = randomUUID();
  const post = () =>
    fetch(`${base}/api/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ count: 100, request_id: id }),
    });
  const response = await post();
  assert.equal(response.status, 201);
  assert.equal((await response.json()).saved, 100);
  assert.equal((await (await post()).json()).duplicate, true);
  await sender.pump();
  let state = await (await fetch(`${base}/api/state`)).json();
  assert.equal(state.central.available, false);
  assert.equal(state.storage.mode, "local-and-central");
  assert.equal(state.local.counts.pending, 100);
  assert.equal(state.messages[0].stage, "local");
  assert.equal((await central.snapshot()).counts.created, 0);
  const schema = local.schema;
  web.close();
  web = null;
  await sender.stop();
  await local.close();
  local = await new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema,
  }).init();
  sender = new AppSender(local, client);
  state = await local.snapshot();
  assert.equal(state.counts.pending, 100);
  assert.match(state.messages[0].last_error, /unavailable/);
});

test("a lost central acknowledgment retries the identical batch without creating duplicates", async () => {
  const submitted = [];
  let loseAck = true;
  sender.intake = {
    submit: async (request) => {
      submitted.push(structuredClone(request));
      const ack = await client.submit(request);
      if (loseAck)
        throw new Error("simulated response lost after central commit");
      return ack;
    },
  };
  await local.enqueue(100);
  await sender.pump();
  assert.equal((await central.snapshot()).counts.created, 100);
  assert.equal((await local.snapshot()).counts.pending, 100);
  await sender.pump();
  assert.equal(submitted.length, 1, "backoff avoids a hot retry loop");
  loseAck = false;
  await sender.setEnabled(true);
  await sender.pump();
  assert.deepEqual(submitted[0], submitted[1]);
  assert.deepEqual((await local.snapshot()).counts, {
    created: 100,
    pending: 0,
    handed_off: 100,
  });
  assert.deepEqual((await central.snapshot()).counts, {
    created: 100,
    sent: 0,
    queued: 100,
  });
});

test("application sender and central publisher pause independently, with no false broker acknowledgment", async () => {
  await sender.setEnabled(false);
  await local.enqueue(1);
  await sender.pump();
  assert.equal((await central.snapshot()).counts.created, 0);
  await sender.setEnabled(true);
  await sender.pump();
  assert.equal((await local.snapshot()).counts.handed_off, 1);
  assert.equal((await central.snapshot()).counts.queued, 1);
  web = createPlaygroundApp(client, { localStore: local, sender });
  const base = await listen(web.app);
  const state = await (await fetch(`${base}/api/state`)).json();
  assert.equal(state.producer_enabled, true);
  assert.equal(state.central.producer_enabled, false);
  assert.equal(state.messages[0].stage, "central");
  assert.equal(state.messages[0].sent_at, null);
});

test("an invalid central acknowledgment never releases local responsibility", async () => {
  await local.enqueue(1);
  sender.intake = {
    submit: async (request) => ({
      status: "accepted",
      request_id: request.request_id,
      accepted: 0,
    }),
  };
  await sender.pump();
  assert.equal((await local.snapshot()).counts.pending, 1);
  assert.match(sender.status.error, /did not confirm/);
});

test("only one sender can own an application outbox", async () => {
  await local.claimSender();
  const second = new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema: local.schema,
  });
  try {
    await assert.rejects(second.claimSender(), /already owns/);
  } finally {
    await second.close();
  }
});

test("an immutable unsequenced batch saved before the upgrade can still drain through the legacy endpoint", async () => {
  const id = randomUUID();
  const eventId = randomUUID();
  const payload = {
    application_id: local.applicationId,
    request_id: id,
    messages: [{ id: eventId, text: "Saved before encounter ordering" }],
  };
  await local.transaction(async (c) => {
    await c.query(
      "INSERT INTO app_outbox(request_id,application_id,payload,message_count) VALUES($1,$2,$3,1)",
      [id, local.applicationId, payload],
    );
    await c.query(
      "INSERT INTO app_messages(event_id,application_id,body,request_id) VALUES($1,$2,$3,$4)",
      [eventId, local.applicationId, payload.messages[0].text, id],
    );
  });
  await sender.pump();
  assert.equal((await local.snapshot()).counts.pending, 0);
  const state = await central.snapshot();
  assert.equal(state.counts.queued, 1);
  assert.equal(state.messages[0].source_version, null);
  assert.deepEqual(
    (
      await local.pool.query(
        "SELECT payload FROM app_outbox WHERE request_id=$1",
        [id],
      )
    ).rows[0].payload,
    payload,
  );
});

test("local database failure returns no successful HTTP save and does not reserve the request ID", async () => {
  await local.pool.query(
    `CREATE FUNCTION reject_local() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'local database failed'; END $$`,
  );
  await local.pool.query(
    "CREATE TRIGGER reject_local BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION reject_local()",
  );
  web = createPlaygroundApp(client, { localStore: local, sender });
  const base = await listen(web.app);
  const id = randomUUID();
  const post = () =>
    fetch(`${base}/api/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ count: 1, request_id: id }),
    });
  const response = await post();
  assert.equal(response.status, 500);
  assert.equal((await response.json()).saved, undefined);
  assert.equal((await local.snapshot()).counts.created, 0);
  await local.pool.query("DROP TRIGGER reject_local ON app_messages");
  assert.equal((await post()).status, 201);
  assert.equal((await local.snapshot()).counts.created, 1);
});
