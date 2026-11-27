import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import { AppSender } from "../../dist/server/producer/outbox-sender.js";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
import { MessageRuntime } from "../../dist/server/delivery/runtime.js";
import { orderingKey } from "../../dist/server/messaging/ordering.js";

import { orderingFixture } from "../helpers/ordering-fixture.js";
const fixture = orderingFixture();
const { a, b, request, accept, receive, rowFor } = fixture;

test("each consumer durably buffers gaps, applies a contiguous sequence after recovery, and ignores old duplicates", async () => {
  const input = request([1, 2, 3]);
  await accept(input);
  const rows = await Promise.all(input.messages.map((m) => rowFor(m.id)));
  const [g, h] = await fixture.central.groups();
  await receive(g.group_id, rows[2], "3");
  let state = await fixture.central.snapshot();
  assert.equal(state.groups[0].received, 0);
  assert.equal(state.groups[0].buffered, 1);
  assert.equal(state.groups[0].streams[0].last_version, "0");
  const other = request([1], b);
  await accept(other);
  await receive(g.group_id, await rowFor(other.messages[0].id), "4");
  assert.equal(
    (await fixture.central.snapshot()).groups[0].received,
    1,
    "a gap does not stop another encounter",
  );
  const reopened = await new MessageStore({
    schema: fixture.central.schema,
  }).init();
  try {
    assert.equal((await reopened.snapshot()).groups[0].buffered, 1);
  } finally {
    await reopened.close();
  }
  await receive(g.group_id, rows[0], "5");
  assert.equal(
    (await fixture.central.snapshot()).groups[0].streams.find(
      (s) => s.encounter_id === a.encounter_id,
    ).last_version,
    "1",
  );
  await receive(g.group_id, rows[1], "6");
  const applied = (
    await fixture.central.pool.query(
      "SELECT source_version,applied_at FROM playground_received WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 ORDER BY applied_order",
      [fixture.central.topic, g.group_id, rows[0].ordering_key],
    )
  ).rows;
  assert.deepEqual(
    applied.map((r) => r.source_version),
    ["1", "2", "3"],
  );
  await receive(g.group_id, rows[1], "7");
  assert.deepEqual(
    (
      await fixture.central.pool.query(
        "SELECT source_version,applied_at FROM playground_received WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 ORDER BY applied_order",
        [fixture.central.topic, g.group_id, rows[0].ordering_key],
      )
    ).rows,
    applied,
  );
  assert.equal((await fixture.central.snapshot()).groups[1].received, 0);
  for (const row of rows) await receive(h.group_id, row);
  state = await fixture.central.snapshot();
  assert.equal(state.groups[0].buffered, 0);
  assert.equal(state.groups[1].received, 3);
  await assert.rejects(
    receive(g.group_id, { ...rows[1], body: "changed content" }),
    /different content/,
  );
  await assert.rejects(
    receive(g.group_id, { ...rows[1], event_id: randomUUID() }),
    /different content/,
  );
});

test("a failed application of a recovered gap rolls back inbox and progress, then safely retries", async () => {
  const input = request([1, 2, 3]);
  await accept(input);
  const rows = await Promise.all(input.messages.map((m) => rowFor(m.id)));
  const [g] = await fixture.central.groups();
  await receive(g.group_id, rows[2]);
  await receive(g.group_id, rows[0]);
  await fixture.central.pool
    .query(`CREATE FUNCTION fail_apply() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF NEW.source_version=3 AND NEW.applied_at IS NOT NULL THEN RAISE EXCEPTION 'business update failed'; END IF; RETURN NEW; END $$`);
  await fixture.central.pool.query(
    "CREATE TRIGGER fail_apply BEFORE UPDATE ON playground_received FOR EACH ROW EXECUTE FUNCTION fail_apply()",
  );
  await assert.rejects(receive(g.group_id, rows[1]), /business update failed/);
  let state = await fixture.central.snapshot();
  assert.equal(state.groups[0].received, 1);
  assert.equal(state.groups[0].buffered, 1);
  assert.equal(state.groups[0].streams[0].last_version, "1");
  await fixture.central.pool.query(
    "DROP TRIGGER fail_apply ON playground_received",
  );
  await receive(g.group_id, rows[1]);
  assert.equal((await fixture.central.snapshot()).groups[0].received, 3);
});

test("consumer validates the Kafka key and commits only after a gap is durably stored", async () => {
  const r = request([3]);
  await accept(r);
  const row = await rowFor(r.messages[0].id);
  const [g] = await fixture.central.groups();
  let options, committed;
  const fake = {
    events: { GROUP_JOIN: "join", CRASH: "crash" },
    on: () => {},
    connect: async () => {},
    subscribe: async () => {},
    run: async (o) => {
      options = o;
    },
    commitOffsets: async (offsets) => {
      assert.equal((await fixture.central.snapshot()).groups[0].buffered, 1);
      committed = offsets[0].offset;
    },
    stop: async () => {},
    disconnect: async () => {},
  };
  fixture.runtime = new MessageRuntime(fixture.central, {
    clientFactory: () => ({ consumer: () => fake }),
  });
  const group = { ...g, client: null };
  fixture.runtime.groups.set(g.group_id, group);
  await fixture.runtime.connectGroup(group);
  const message = {
    offset: "9007199254740993",
    key: Buffer.from(fixture.central.key(row)),
    value: Buffer.from(JSON.stringify(fixture.central.payload(row))),
  };
  const batch = {
    batch: { topic: fixture.central.topic, partition: 0, messages: [message] },
    isRunning: () => true,
    isStale: () => false,
    resolveOffset: () => {},
    heartbeat: async () => {},
  };
  await options.eachBatch(batch);
  assert.equal(committed, "9007199254740994");
  message.key = Buffer.from("wrong-key");
  committed = undefined;
  await assert.rejects(options.eachBatch(batch), /ordering key/);
  assert.equal(committed, undefined);
});

test("versions retain 64-bit precision and tenants/applications have independent sequences", async () => {
  await fixture.local.pool.query(
    "INSERT INTO app_streams(application_id,tenant_id,encounter_id,last_version) VALUES($1,$2,$3,$4)",
    [
      fixture.local.applicationId,
      a.tenant_id,
      a.encounter_id,
      "9007199254740992",
    ],
  );
  const saved = await fixture.local.enqueue(1, randomUUID(), a);
  assert.equal(saved.first_version, "9007199254740993");
  const queued = await fixture.local.next();
  await accept(queued.payload);
  await fixture.central.pool.query(
    "UPDATE playground_streams SET published_version=$1 WHERE ordering_key=$2",
    ["9007199254740992", queued.ordering_key],
  );
  const row = await fixture.central.next();
  assert.equal(fixture.central.payload(row).version, "9007199254740993");
  await fixture.central.sent(row.event_id, { partition: 0, baseOffset: "0" });
  const [g] = await fixture.central.groups();
  await fixture.central.pool.query(
    "INSERT INTO playground_consumer_streams(topic,group_id,ordering_key,last_version) VALUES($1,$2,$3,$4)",
    [
      fixture.central.topic,
      g.group_id,
      queued.ordering_key,
      "9007199254740992",
    ],
  );
  await receive(g.group_id, row);
  assert.equal(
    (await fixture.central.snapshot()).groups[0].streams[0].last_version,
    "9007199254740993",
  );
  await accept(request([1], a, "other-app"));
  await accept(request([1], { ...a, tenant_id: "other-customer" }));
  assert.equal((await fixture.central.snapshot()).ordering.length, 3);
  assert.notEqual(orderingKey("other-app", a), queued.ordering_key);
});
