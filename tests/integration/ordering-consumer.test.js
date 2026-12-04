import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { directFixture } from "../helpers/direct-fixture.js";
import { ConsumerStore } from "../../dist/server/consumer/postgres/store.js";
import { consumerSnapshot } from "../../dist/server/consumer/postgres/snapshot.js";
import { applyBatch } from "../../dist/server/delivery/batch.js";
import { orderingKey } from "../../dist/server/messaging/ordering.js";
import { testDatabaseUrl } from "../helpers/test-database.js";
const f = directFixture();
const identity = {
  application_id: "test-source",
  tenant_id: "customer",
  encounter_id: "a",
};
const event = (version, extra = {}) => ({
  id: randomUUID(),
  number: String(version),
  text: `Update ${version}`,
  created_at: new Date().toISOString(),
  ...identity,
  ...extra,
  version: String(version),
});
const record = (payload, offset = "0") => ({
  topic: f.inbox.topic,
  partition: 0,
  message: {
    offset,
    key: Buffer.from(orderingKey(payload.application_id, payload)),
    value: Buffer.from(JSON.stringify(payload)),
  },
});
const snapshot = () => consumerSnapshot(f.inbox);

test("consumer buffers gaps durably, processes unrelated encounters, recovers in order and ignores duplicate delivery", async () => {
  const [a, b] = await f.inbox.groups();
  const events = [event(1), event(2), event(3)];
  await f.inbox.receive(a.group_id, record(events[2]));
  assert.equal((await snapshot()).groups[0].buffered, 1);
  await f.inbox.receive(
    a.group_id,
    record(event(1, { encounter_id: "other" })),
  );
  assert.equal((await snapshot()).groups[0].received, 1);
  const reopened = await new ConsumerStore({
    connectionString: testDatabaseUrl(),
    schema: f.inbox.schema,
  }).init();
  try {
    assert.equal((await consumerSnapshot(reopened)).groups[0].buffered, 1);
  } finally {
    await reopened.close();
  }
  await f.inbox.receive(a.group_id, record(events[0]));
  await f.inbox.receive(a.group_id, record(events[1]));
  const ordered = async () =>
    (
      await f.inbox.pool.query(
        "SELECT source_version,applied_at FROM consumer_inbox WHERE group_id=$1 AND payload->>'encounter_id'='a' ORDER BY applied_order",
        [a.group_id],
      )
    ).rows;
  const before = await ordered();
  assert.deepEqual(
    before.map((r) => r.source_version),
    ["1", "2", "3"],
  );
  await f.inbox.receive(a.group_id, record(events[1], "8"));
  assert.deepEqual(await ordered(), before);
  for (const message of events)
    await f.inbox.receive(b.group_id, record(message));
  assert.equal((await snapshot()).groups[1].received, 3);
  await assert.rejects(
    f.inbox.receive(a.group_id, record({ ...events[1], text: "changed" })),
    /different content/,
  );
  await assert.rejects(
    f.inbox.receive(a.group_id, record({ ...events[1], id: randomUUID() })),
    /different content/,
  );
});
test("a failed business application rolls back the recovered inbox entry and progress together", async () => {
  const [group] = await f.inbox.groups();
  const events = [event(1), event(2), event(3)];
  await f.inbox.receive(group.group_id, record(events[2]));
  await f.inbox.receive(group.group_id, record(events[0]));
  await f.inbox.pool.query(
    `CREATE FUNCTION fail_apply() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.source_version=3 AND NEW.applied_at IS NOT NULL THEN RAISE EXCEPTION 'business update failed'; END IF; RETURN NEW; END $$`,
  );
  await f.inbox.pool.query(
    "CREATE TRIGGER fail_apply BEFORE UPDATE ON consumer_inbox FOR EACH ROW EXECUTE FUNCTION fail_apply()",
  );
  await assert.rejects(
    f.inbox.receive(group.group_id, record(events[1])),
    /business update failed/,
  );
  let state = await snapshot();
  assert.equal(state.groups[0].received, 1);
  assert.equal(state.groups[0].buffered, 1);
  assert.equal(state.groups[0].streams[0].last_version, "1");
  await f.inbox.pool.query("DROP TRIGGER fail_apply ON consumer_inbox");
  await f.inbox.receive(group.group_id, record(events[1]));
  assert.equal((await snapshot()).groups[0].received, 3);
});
test("Kafka offsets advance only after durable receipt, retain 64-bit precision and do not advance after invalid input or database failure", async () => {
  const [group] = await f.inbox.groups();
  const message = record(event(3), "9007199254740993").message;
  let committed;
  const client = {
    commitOffsets: async (offsets) => {
      assert.equal((await snapshot()).groups[0].buffered, 1);
      committed = offsets[0].offset;
    },
  };
  const batch = {
    batch: { topic: f.inbox.topic, partition: 0, messages: [message] },
    isRunning: () => true,
    isStale: () => false,
    resolveOffset: () => {},
    heartbeat: async () => {},
  };
  await applyBatch(f.inbox, client, group, () => false, batch);
  assert.equal(committed, "9007199254740994");
  committed = undefined;
  message.key = Buffer.from("wrong-key");
  await assert.rejects(
    applyBatch(f.inbox, client, group, () => false, batch),
    /ordering key/,
  );
  assert.equal(committed, undefined);
  message.key = record(event(3)).message.key;
  const original = f.inbox.receive.bind(f.inbox);
  f.inbox.receive = async () => {
    throw new Error("database down");
  };
  await assert.rejects(
    applyBatch(f.inbox, client, group, () => false, batch),
    /database down/,
  );
  assert.equal(committed, undefined);
  f.inbox.receive = original;
});
test("consumer versions retain 64-bit precision and source/tenant identities have independent progress", async () => {
  const [group] = await f.inbox.groups();
  const key = orderingKey(identity.application_id, identity);
  await f.inbox.pool.query(
    "INSERT INTO consumer_streams(topic,group_id,ordering_key,last_version) VALUES($1,$2,$3,$4)",
    [f.inbox.topic, group.group_id, key, "9007199254740992"],
  );
  await f.inbox.receive(group.group_id, record(event("9007199254740993")));
  await f.inbox.receive(
    group.group_id,
    record(event(1, { application_id: "other-source" })),
  );
  await f.inbox.receive(
    group.group_id,
    record(event(1, { tenant_id: "other-customer" })),
  );
  const streams = (await snapshot()).groups[0].streams;
  assert.equal(streams.length, 3);
  assert.equal(
    streams.find((s) => s.ordering_key === key).last_version,
    "9007199254740993",
  );
});
