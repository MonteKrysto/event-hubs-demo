// Direct Kafka publication, real emulator traffic, isolated source identity and database schemas.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { kafka } from "../../dist/server/infrastructure/kafka/client.js";
import { waitReady } from "../../dist/server/infrastructure/kafka/readiness.js";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import { OutboxPublisher } from "../../dist/server/producer/outbox-publisher.js";
import { ConsumerStore } from "../../dist/server/consumer/postgres/store.js";
import { testDatabaseUrl } from "../helpers/test-database.js";
import { ConsumerRuntime } from "../../dist/server/consumer/runtime.js";
import { consumerSnapshot } from "../../dist/server/consumer/postgres/snapshot.js";
import { orderingKey } from "../../dist/server/messaging/ordering.js";

const unique = randomUUID().replaceAll("-", "");
const topic = "demo-messages-tests";
const local = await new AppStore({
  connectionString: testDatabaseUrl(),
  schema: `direct_source_${unique}`,
  applicationId: `acceptance-${unique}`,
  topic,
}).init();
const inbox = await new ConsumerStore({
  connectionString: testDatabaseUrl(),
  schema: `direct_inbox_${unique}`,
  topic,
}).init();
let publisher, runtime, manual;
async function until(check, label, timeout = 90000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await check()) return;
    await sleep(150);
  }
  throw new Error(`Timed out: ${label}`);
}
async function received(groupId) {
  return (
    await inbox.pool.query(
      "SELECT COUNT(*)::int AS n FROM consumer_inbox WHERE topic=$1 AND group_id=$2 AND payload->>'application_id'=$3 AND applied_at IS NOT NULL",
      [topic, groupId, local.applicationId],
    )
  ).rows[0].n;
}
function consumers() {
  return new ConsumerRuntime(inbox, () => consumerSnapshot(inbox), kafka);
}
function unreachable(id, retries) {
  const previous = process.env.KAFKA_BOOTSTRAP_SERVERS;
  try {
    process.env.KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:1";
    return kafka(id, retries);
  } finally {
    if (previous === undefined) delete process.env.KAFKA_BOOTSTRAP_SERVERS;
    else process.env.KAFKA_BOOTSTRAP_SERVERS = previous;
  }
}
try {
  await waitReady(90000, topic);
  for (const group of await inbox.groups())
    await inbox.pool.query(
      "UPDATE consumer_groups SET group_id=$3 WHERE topic=$1 AND group_id=$2",
      [topic, group.group_id, `${group.group_id}-${unique}`],
    );
  const [a, b] = await inbox.groups();
  runtime = consumers();
  await runtime.start();
  publisher = new OutboxPublisher(local, kafka);
  await publisher.setEnabled(false);
  await publisher.start();
  const request = randomUUID();
  await local.enqueue(100, request);
  assert.equal((await local.enqueue(100, request)).duplicate, true);
  await sleep(500);
  assert.equal((await local.publicationSnapshot()).counts.pending, 100);
  assert.equal(await received(a.group_id), 0);
  console.log(
    "PASS: 100 business records and their outbox commit while the Kafka publisher is off.",
  );
  await publisher.setEnabled(true);
  await until(
    async () =>
      (await local.publicationSnapshot()).counts.sent === 100 &&
      (await received(a.group_id)) === 100 &&
      (await received(b.group_id)) === 100,
    "both groups receive direct publications",
  );
  assert.equal(
    (
      await inbox.pool.query(
        "SELECT count(*)::int AS n FROM pg_tables WHERE schemaname=current_schema() AND tablename IN ('playground_messages','intake_requests')",
      )
    ).rows[0].n,
    0,
  );
  console.log(
    "PASS: local outbox publishes directly over Kafka; both groups receive all 100 with zero central intake writes.",
  );
  await runtime.setGroup(a.group_id, false);
  await local.enqueue(100);
  await until(
    async () =>
      (await local.publicationSnapshot()).counts.sent === 200 &&
      (await received(b.group_id)) === 200,
    "B progresses independently",
  );
  assert.equal(await received(a.group_id), 100);
  await runtime.setGroup(a.group_id, true);
  await until(async () => (await received(a.group_id)) === 200, "A catches up");
  console.log(
    "PASS: one group pauses while the other progresses; resuming catches up from Kafka.",
  );
  await runtime.setGroup(b.group_id, false);
  await runtime.stop();
  runtime = null;
  await publisher.setEnabled(false);
  await local.enqueue(1);
  await publisher.stop();
  publisher = null;
  await publisherRestart();
  assert.equal(await local.enabled(), false);
  assert.equal((await local.publicationSnapshot()).counts.pending, 1);
  await publisher.setEnabled(true);
  await until(
    async () => (await local.publicationSnapshot()).counts.sent === 201,
    "publishing with consumer service entirely stopped",
  );
  assert.equal(await received(a.group_id), 200);
  runtime = consumers();
  await runtime.start();
  await until(
    async () => (await received(a.group_id)) === 201,
    "consumer resumes durable progress",
  );
  assert.equal(await received(b.group_id), 200);
  await runtime.setGroup(b.group_id, true);
  await until(
    async () => (await received(b.group_id)) === 201,
    "B resumes after service restart",
  );
  console.log(
    "PASS: publication continues with consumer service stopped; producer restart preserves pending work and consumers recover their bookmarks.",
  );
  await publisher.stop();
  publisher = new OutboxPublisher(local, unreachable);
  await local.enqueue(1);
  await publisher.pump();
  assert.equal((await local.publicationSnapshot()).counts.pending, 1);
  assert.equal(publisher.status.status, "error");
  await publisher.stop();
  publisher = new OutboxPublisher(local, kafka);
  await publisher.setEnabled(true);
  await publisher.start();
  await until(
    async () =>
      (await local.publicationSnapshot()).counts.sent === 202 &&
      (await received(a.group_id)) === 202 &&
      (await received(b.group_id)) === 202,
    "reconnect after actual broker endpoint failure",
  );
  console.log(
    "PASS: an unreachable Kafka endpoint leaves the local event pending; reconnect and restart deliver it.",
  );
  for (const group of [a, b]) {
    const rows = (
      await inbox.pool.query(
        "SELECT source_version,partition_id FROM consumer_inbox WHERE topic=$1 AND group_id=$2 AND payload->>'application_id'=$3 AND payload->>'encounter_id'='encounter-1001' ORDER BY applied_order",
        [topic, group.group_id, local.applicationId],
      )
    ).rows;
    assert.deepEqual(
      rows.map((r) => r.source_version),
      Array.from({ length: 202 }, (_, i) => String(i + 1)),
    );
    assert.equal(new Set(rows.map((r) => r.partition_id)).size, 1);
  }
  console.log(
    "PASS: both groups applied all 202 source versions in order on a stable partition.",
  );
  manual = kafka("direct-ordering-test", 0).producer({
    allowAutoTopicCreation: false,
    maxInFlightRequests: 1,
  });
  await manual.connect();
  const messages = new Map();
  async function send(version, encounter_id = "gap-encounter") {
    const identity = { tenant_id: "ordering-test", encounter_id };
    const key = `${encounter_id}:${version}`;
    if (!messages.has(key))
      messages.set(key, {
        id: randomUUID(),
        number: String(900000 + version),
        text: `Update ${version}`,
        created_at: new Date().toISOString(),
        application_id: local.applicationId,
        ...identity,
        version: String(version),
      });
    await manual.send({
      topic,
      acks: -1,
      messages: [
        {
          key: orderingKey(local.applicationId, identity),
          value: JSON.stringify(messages.get(key)),
        },
      ],
    });
  }
  await send(3);
  await send(1, "unrelated");
  await until(
    async () =>
      (await received(a.group_id)) === 203 &&
      (await received(b.group_id)) === 203,
    "unrelated encounter passes buffered version",
  );
  assert.equal(
    (
      await inbox.pool.query(
        "SELECT COUNT(*)::int AS n FROM consumer_inbox WHERE payload->>'id'=$1 AND applied_at IS NULL",
        [messages.get("gap-encounter:3").id],
      )
    ).rows[0].n,
    2,
  );
  await send(1);
  await until(
    async () =>
      (await received(a.group_id)) === 204 &&
      (await received(b.group_id)) === 204,
    "gap encounter version 1",
  );
  await send(2);
  await until(
    async () =>
      (await received(a.group_id)) === 206 &&
      (await received(b.group_id)) === 206,
    "version 2 releases buffered 3",
  );
  await send(2);
  await sleep(800);
  for (const group of [a, b]) {
    const rows = (
      await inbox.pool.query(
        "SELECT source_version FROM consumer_inbox WHERE group_id=$1 AND payload->>'application_id'=$2 AND payload->>'encounter_id'='gap-encounter' ORDER BY applied_order",
        [group.group_id, local.applicationId],
      )
    ).rows;
    assert.deepEqual(
      rows.map((r) => r.source_version),
      ["1", "2", "3"],
    );
  }
  console.log(
    "PASS: real Kafka arrival 3, 1, 2 is applied 1, 2, 3, unrelated work proceeds, and a duplicate is harmless.",
  );
} finally {
  await manual?.disconnect();
  await publisher?.stop();
  await runtime?.stop();
  for (const store of [local, inbox]) {
    await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
    await store.close();
  }
}
async function publisherRestart() {
  publisher = new OutboxPublisher(local, kafka);
  await publisher.start();
}
