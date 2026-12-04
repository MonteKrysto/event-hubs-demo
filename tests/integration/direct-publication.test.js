import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { directFixture } from "../helpers/direct-fixture.js";
import { consumerSnapshot } from "../../dist/server/consumer/postgres/snapshot.js";

const f = directFixture();
const a = { tenant_id: "customer", encounter_id: "a" },
  b = { ...a, encounter_id: "b" };

test("direct publication saves locally while off and resumes after reopening the producer database", async () => {
  await f.publisher.setEnabled(false);
  const id = randomUUID();
  await f.local.enqueue(100, id, a);
  assert.equal((await f.local.enqueue(100, id, a)).duplicate, true);
  await f.publisher.pump();
  assert.equal(f.packets.length, 0);
  await f.reopen();
  assert.equal((await f.snapshot()).counts.pending, 100);
  assert.equal(await f.local.enabled(), false);
  await f.publisher.setEnabled(true);
  await f.publisher.pump();
  assert.deepEqual((await f.snapshot()).counts, {
    created: 100,
    pending: 0,
    sent: 100,
  });
  assert.equal(f.packets.length, 100);
  assert.deepEqual(
    f.packets.map((p) => JSON.parse(p.messages[0].value).version),
    Array.from({ length: 100 }, (_, i) => String(i + 1)),
  );
  assert.equal(new Set(f.packets.map((p) => p.messages[0].key)).size, 1);
  assert.equal(
    (
      await f.inbox.pool.query(
        "SELECT COUNT(*)::int AS n FROM pg_tables WHERE schemaname=current_schema() AND tablename IN ('playground_messages','intake_requests')",
      )
    ).rows[0].n,
    0,
  );
});

test("a broker outage retains the event; retry uses the identical key and payload and preserves 64-bit offsets", async () => {
  await f.local.enqueue(1, undefined, a);
  f.send = async () => {
    throw new Error("broker unavailable");
  };
  await f.publisher.pump();
  assert.equal((await f.snapshot()).counts.pending, 1);
  assert.match(f.publisher.status.error, /broker unavailable/);
  await f.publisher.pump();
  assert.equal(f.packets.length, 1, "durable backoff prevents a hot retry");
  await f.reopen();
  f.send = async (r) => [
    { topicName: r.topic, partition: 1, baseOffset: "9007199254740993" },
  ];
  await f.publisher.setEnabled(true);
  await f.publisher.pump();
  assert.deepEqual(f.packets[0], f.packets[1]);
  const state = await f.snapshot();
  assert.equal(state.counts.sent, 1);
  assert.equal(state.messages[0].kafka_offset, "9007199254740993");
});

test("a connection failure retains the event before any send", async () => {
  await f.local.enqueue(1);
  f.connect = async () => {
    throw new Error("connection refused");
  };
  await f.publisher.pump();
  assert.equal(f.packets.length, 0);
  assert.equal((await f.snapshot()).counts.pending, 1);
  assert.match(f.publisher.status.error, /connection refused/);
});

test("invalid broker acknowledgments never mark the local event published", async () => {
  await f.local.enqueue(1);
  for (const ack of [
    [],
    [{ topicName: "wrong", partition: 0, baseOffset: "1" }],
    [{ topicName: f.local.topic, partition: 0, baseOffset: "-1" }],
  ]) {
    f.send = async () => ack;
    await f.publisher.setEnabled(true);
    await f.publisher.pump();
    assert.equal((await f.snapshot()).counts.pending, 1);
    assert.match(f.publisher.status.error, /did not acknowledge/);
  }
});

test("partial batches resume only unsent events and a blocked encounter does not block another", async () => {
  await f.local.enqueue(100, undefined, a);
  await f.local.enqueue(1, undefined, b);
  f.send = async (r) => {
    const value = JSON.parse(r.messages[0].value);
    if (value.encounter_id === "a" && value.version === "7")
      throw new Error("seventh delivery uncertain");
    return [
      {
        topicName: r.topic,
        partition: 0,
        baseOffset: String(f.packets.length),
      },
    ];
  };
  await f.publisher.pump();
  assert.deepEqual((await f.snapshot()).counts, {
    created: 101,
    pending: 94,
    sent: 7,
  });
  assert.equal(
    JSON.parse(f.packets.at(-1).messages[0].value).encounter_id,
    "b",
  );
  await f.reopen();
  f.send = null;
  await f.publisher.setEnabled(true);
  await f.publisher.pump();
  assert.equal((await f.snapshot()).counts.sent, 101);
  const versions = f.packets
    .map((p) => JSON.parse(p.messages[0].value))
    .filter((p) => p.encounter_id === "a")
    .map((p) => p.version);
  assert.deepEqual(versions, [
    ...Array.from({ length: 7 }, (_, i) => String(i + 1)),
    ...Array.from({ length: 94 }, (_, i) => String(i + 7)),
  ]);
  assert(
    (
      await f.local.pool.query("SELECT published_at FROM app_outbox")
    ).rows.every((r) => r.published_at),
  );
});

test("failure recording a broker acknowledgment leaves the original event retryable and consumers deduplicate the replay", async () => {
  await f.local.enqueue(1, undefined, a);
  const [group] = await f.inbox.groups();
  let offset = 0;
  f.send = async (r) => {
    await f.inbox.receive(group.group_id, {
      topic: r.topic,
      partition: 0,
      message: {
        key: Buffer.from(r.messages[0].key),
        value: Buffer.from(r.messages[0].value),
        offset: String(offset++),
      },
    });
    return [
      { topicName: r.topic, partition: 0, baseOffset: String(offset - 1) },
    ];
  };
  await f.local.pool.query(
    `CREATE FUNCTION reject_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.sent_at IS NOT NULL THEN RAISE EXCEPTION 'ack save failed'; END IF; RETURN NEW; END $$`,
  );
  await f.local.pool.query(
    "CREATE TRIGGER reject_ack BEFORE UPDATE ON app_messages FOR EACH ROW EXECUTE FUNCTION reject_ack()",
  );
  await f.publisher.pump();
  assert.equal((await f.snapshot()).counts.pending, 1);
  assert.equal((await consumerSnapshot(f.inbox)).groups[0].received, 1);
  await f.local.pool.query("DROP TRIGGER reject_ack ON app_messages");
  await f.publisher.setEnabled(true);
  await f.publisher.pump();
  assert.equal((await f.snapshot()).counts.sent, 1);
  assert.equal((await consumerSnapshot(f.inbox)).groups[0].received, 1);
  assert.deepEqual(f.packets[0], f.packets[1]);
});
