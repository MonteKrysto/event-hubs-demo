import {kafka} from "../../dist/server/infrastructure/kafka/client.js";
// Real Event Hubs traffic, isolated from the business demo and the browser topic.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
import { MessageRuntime } from "../../dist/server/delivery/runtime.js";
import { waitReady } from "../../dist/server/infrastructure/kafka/readiness.js";
import { once } from "node:events";
import { createIntakeApp } from "../../dist/server/intake/http/app.js";
import { IntakeClient } from "../../dist/server/producer/intake-client.js";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import {AppSender} from "../../dist/server/producer/outbox-sender.js";

const schema = `messaging_acceptance_${randomUUID().replaceAll("-", "")}`;
const store = await new MessageStore({
  schema,
  topic: "demo-messages-tests",
}).init();
let runtime;
let sender;
const local = await new AppStore({
  connectionString: process.env.DATABASE_URL,
  applicationId: `acceptance-${randomUUID()}`,
  schema: `source_${schema}`,
}).init();
let server, client;
async function startHttp() {
  server = createIntakeApp({runtime,store}, { apiKey: "acceptance-intake-key" }).listen(
    0,
    "127.0.0.1",
  );
  await once(server, "listening");
  client = new IntakeClient({
    baseUrl: `http://127.0.0.1:${server.address().port}`,
    apiKey: "acceptance-intake-key",
  });
  if (sender) sender.intake = client;
}
async function stopHttp() {
  if (server) {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    server = null;
  }
}
async function until(check, label, timeout = 60000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await check()) return;
    await sleep(150);
  }
  throw new Error(`Timed out: ${label}`);
}
async function ownReceived(groupId) {
  return (
    await store.pool.query(
      `SELECT COUNT(*)::int AS count FROM playground_received r JOIN playground_messages m ON m.event_id=r.event_id WHERE r.topic=$1 AND r.group_id=$2 AND r.applied_at IS NOT NULL`,
      [store.topic, groupId],
    )
  ).rows[0].count;
}
try {
  await waitReady(90000, store.topic);
  // Unique groups isolate broker offsets from previous acceptance runs.
  for (const group of await store.groups())
    await store.pool.query(
      "UPDATE playground_groups SET group_id=$3 WHERE topic=$1 AND group_id=$2",
      [store.topic, group.group_id, `${group.group_id}-${schema}`],
    );
  await store.setProducer(false);
  runtime = new MessageRuntime(store,{clientFactory:kafka});
  await runtime.start();
  await startHttp();
  const [a, b] = await store.groups();
  sender = new AppSender(local, client);
  await sender.setEnabled(false);
  await sender.start();
  const firstRequestId = randomUUID();
  await local.enqueue(100, firstRequestId);
  assert.equal((await local.enqueue(100, firstRequestId)).duplicate, true);
  await sleep(500);
  assert.equal((await local.snapshot()).counts.pending, 100);
  assert.equal((await store.snapshot()).counts.created, 0);
  console.log(
    "PASS: application saves 100 business records and an outbox batch while its sender is off.",
  );
  await sender.setEnabled(true);
  await until(
    async () => (await local.snapshot()).counts.pending === 0,
    "local handoff to central intake",
  );
  await sleep(800);
  assert.deepEqual((await store.snapshot()).counts, {
    created: 100,
    sent: 0,
    queued: 100,
  });
  assert.equal(await ownReceived(a.group_id), 0);
  console.log(
    "PASS: application hands off 100 messages; central publisher is off, so they wait centrally with no Kafka sends.",
  );

  await client.setProducer(true);
  await until(
    async () =>
      (await store.snapshot()).counts.sent === 100 &&
      (await ownReceived(a.group_id)) === 100 &&
      (await ownReceived(b.group_id)) === 100,
    "both groups receive the queued batch",
  );
  console.log(
    "PASS: resuming producer drains the outbox; both independent Kafka groups receive all 100.",
  );

  await client.setGroup(a.group_id, false);
  await local.enqueue(100);
  await until(
    async () =>
      (await store.snapshot()).counts.sent === 200 &&
      (await ownReceived(b.group_id)) === 200,
    "Group B continues while A is off",
  );
  assert.equal(await ownReceived(a.group_id), 100);
  assert.equal(
    (await store.snapshot()).groups.find(
      (group) => group.group_id === a.group_id,
    ).waiting,
    100,
  );
  console.log(
    "PASS: Group A stops at 100 while Group B reaches 200; 100 messages wait for A.",
  );

  await client.setGroup(a.group_id, true);
  await until(
    async () => (await ownReceived(a.group_id)) === 200,
    "Group A catches up",
  );
  assert.equal(await ownReceived(b.group_id), 200);
  console.log(
    "PASS: Group A resumes from its committed position and catches up independently.",
  );

  // Entire Node worker restart: controls, pending messages, and consumer progress persist.
  await client.setProducer(false);
  await client.setGroup(b.group_id, false);
  // Actual intake outage: local save still works, then the sender restarts before retrying.
  await stopHttp();
  await local.enqueue(1);
  await sender.setEnabled(true);
  await sender.pump();
  assert.equal((await local.snapshot()).counts.pending, 1);
  assert.equal((await store.snapshot()).counts.created, 200);
  await sender.stop();
  sender = null;
  await runtime.stop();
  runtime = null;
  runtime = new MessageRuntime(store,{clientFactory:kafka});
  await runtime.start();
  await startHttp();
  sender = new AppSender(local, client);
  await sender.setEnabled(true);
  await sender.start();
  await until(
    async () => (await local.snapshot()).counts.pending === 0,
    "pending local batch survives sender restart and is accepted centrally",
  );
  assert.equal((await store.snapshot()).producer_enabled, false);
  assert.equal(
    (await store.groups()).find((group) => group.group_id === b.group_id)
      .enabled,
    false,
  );
  await client.setProducer(true);
  await until(
    async () => (await ownReceived(a.group_id)) === 201,
    "new worker publishes pending message",
  );
  assert.equal(await ownReceived(b.group_id), 200);
  await client.setGroup(b.group_id, true);
  await until(
    async () => (await ownReceived(b.group_id)) === 201,
    "Group B catches up after worker restart",
  );
  assert.equal((await store.snapshot()).counts.queued, 0);
  console.log(
    "PASS: intake outage and sender/central worker restarts preserve local pending messages, off controls, and group progress.",
  );
  // Every actual application event used one encounter key, including the restart and retry.
  for (const group of [a, b]) {
    const rows = (
      await store.pool.query(
        `SELECT m.source_version,r.partition_id,r.applied_order FROM playground_received r JOIN playground_messages m ON m.event_id=r.event_id
      WHERE r.topic=$1 AND r.group_id=$2 AND m.ordering_key=$3 ORDER BY r.applied_order`,
        [
          store.topic,
          group.group_id,
          (
            await local.pool.query(
              "SELECT ordering_key FROM app_outbox LIMIT 1",
            )
          ).rows[0].ordering_key,
        ],
      )
    ).rows;
    assert.deepEqual(
      rows.map((row) => row.source_version),
      Array.from({ length: 201 }, (_, i) => String(i + 1)),
    );
    assert.equal(new Set(rows.map((row) => row.partition_id)).size, 1);
  }
  console.log(
    "PASS: both real Kafka groups applied all 201 encounter versions in order, on one stable partition.",
  );

  const ordered = (version, encounter_id = "gap-encounter") => ({
    application_id: local.applicationId,
    request_id: randomUUID(),
    messages: [
      {
        id: randomUUID(),
        text: `Update ${version}`,
        tenant_id: "ordering-test",
        encounter_id,
        version: String(version),
      },
    ],
  });
  const third = ordered(3);
  await client.submit(third);
  await client.submit(ordered(1, "unrelated-encounter"));
  await until(
    async () =>
      (await ownReceived(a.group_id)) === 202 &&
      (await ownReceived(b.group_id)) === 202,
    "unrelated encounter proceeds past the gap",
  );
  assert.equal(
    (
      await store.pool.query(
        "SELECT sent_at FROM playground_messages WHERE event_id=$1",
        [third.messages[0].id],
      )
    ).rows[0].sent_at,
    null,
  );
  await client.submit(ordered(1));
  await until(
    async () =>
      (await ownReceived(a.group_id)) === 203 &&
      (await ownReceived(b.group_id)) === 203,
    "version 1 publishes before queued version 3",
  );
  assert.equal(
    (
      await store.pool.query(
        "SELECT sent_at FROM playground_messages WHERE event_id=$1",
        [third.messages[0].id],
      )
    ).rows[0].sent_at,
    null,
  );
  await client.submit(ordered(2));
  await until(
    async () =>
      (await ownReceived(a.group_id)) === 205 &&
      (await ownReceived(b.group_id)) === 205,
    "missing version 2 releases version 3",
  );
  for (const group of [a, b]) {
    const rows = (
      await store.pool.query(
        `SELECT m.source_version FROM playground_received r JOIN playground_messages m ON m.event_id=r.event_id WHERE r.topic=$1 AND r.group_id=$2 AND m.encounter_id='gap-encounter' ORDER BY r.applied_order`,
        [store.topic, group.group_id],
      )
    ).rows;
    assert.deepEqual(
      rows.map((row) => row.source_version),
      ["1", "2", "3"],
    );
  }
  console.log(
    "PASS: actual HTTP arrival 3, 1, 2 is published and applied 1, 2, 3; another encounter proceeds while the gap waits.",
  );
} catch (error) {
  const state = await runtime?.snapshot();
  console.error(
    "Acceptance state:",
    JSON.stringify({
      counts: state?.counts,
      producer: state?.producer,
      groups: state?.groups.map(
        ({ group_id, status, received, waiting, error }) => ({
          group_id,
          status,
          received,
          waiting,
          error,
        }),
      ),
    }),
  );
  throw error;
} finally {
  await sender?.stop();
  await stopHttp();
  await runtime?.stop();
  await store.pool.query(`DROP SCHEMA "${schema}" CASCADE`);
  await store.close();
  await local.pool.query(`DROP SCHEMA "${local.schema}" CASCADE`);
  await local.close();
}
