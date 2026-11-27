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

test("concurrent application saves allocate contiguous encounter versions; retries and rolled-back saves consume no version", async () => {
  const id = randomUUID();
  await Promise.all([
    fixture.local.enqueue(1, id, a),
    fixture.local.enqueue(1, id, a),
    ...Array.from({ length: 5 }, () =>
      fixture.local.enqueue(1, randomUUID(), a),
    ),
  ]);
  assert.deepEqual(
    (
      await fixture.local.pool.query(
        "SELECT source_version FROM app_messages ORDER BY source_version",
      )
    ).rows.map((row) => row.source_version),
    ["1", "2", "3", "4", "5", "6"],
  );
  await fixture.local.pool.query(
    `CREATE FUNCTION fail_save() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'save failed'; END $$`,
  );
  await fixture.local.pool.query(
    "CREATE TRIGGER fail_save BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION fail_save()",
  );
  await assert.rejects(
    fixture.local.enqueue(1, randomUUID(), a),
    /save failed/,
  );
  await fixture.local.pool.query("DROP TRIGGER fail_save ON app_messages");
  assert.equal(
    (await fixture.local.enqueue(1, randomUUID(), a)).first_version,
    "7",
  );
  assert.equal(
    (await fixture.local.enqueue(100, randomUUID(), a)).last_version,
    "107",
  );
  assert.equal(
    (await fixture.local.enqueue(1, randomUUID(), b)).first_version,
    "1",
  );
  await assert.rejects(
    fixture.local.enqueue(1, id, b),
    (error) => error.status === 409,
  );
});

test("a failed local handoff blocks only that encounter; restart retries the same event before its successor", async () => {
  await fixture.local.enqueue(1, randomUUID(), a);
  await fixture.local.enqueue(1, randomUUID(), a);
  await fixture.local.enqueue(1, randomUUID(), b);
  const calls = [];
  let fail = true;
  const client = {
    submit: async (payload) => {
      calls.push(structuredClone(payload));
      if (fail && payload.messages[0].encounter_id === a.encounter_id)
        throw new Error("simulated encounter handoff failure");
      return accept(payload);
    },
  };
  fixture.sender = new AppSender(fixture.local, client);
  await fixture.sender.pump();
  assert.deepEqual(
    calls.map((r) => [r.messages[0].encounter_id, r.messages[0].version]),
    [
      ["encounter-a", "1"],
      ["encounter-b", "1"],
    ],
  );
  assert.equal((await fixture.local.snapshot()).counts.pending, 2);
  const schema = fixture.local.schema;
  await fixture.sender.stop();
  await fixture.local.close();
  fixture.local = await new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema,
  }).init();
  fixture.sender = new AppSender(fixture.local, client);
  fail = false;
  await fixture.sender.setEnabled(true);
  await fixture.sender.pump();
  assert.deepEqual(calls[0], calls[2]);
  assert.equal(calls[3].messages[0].version, "2");
  assert.equal((await fixture.local.snapshot()).counts.pending, 0);
});

test("intake can accept shuffled versions but publishes only contiguous source versions; other encounters proceed", async () => {
  const shuffled = request([3, 1]);
  await accept(shuffled);
  await accept(request([1], b));
  let next = await fixture.central.next();
  assert.equal(next.source_version, "1");
  await fixture.central.sent(next.event_id, { partition: 0, baseOffset: "0" });
  next = await fixture.central.next();
  assert.equal(next.encounter_id, b.encounter_id);
  await fixture.central.sent(next.event_id, { partition: 1, baseOffset: "0" });
  assert.equal(await fixture.central.next(), null);
  const gap = (await fixture.central.snapshot()).ordering.find(
    (s) => s.encounter_id === a.encounter_id,
  );
  assert.equal(gap.expected_version, "2");
  assert.equal(gap.next_queued_version, "3");
  await assert.rejects(
    fixture.central.sent(shuffled.messages[0].id, {
      partition: 0,
      baseOffset: "1",
    }),
    /predecessor/,
  );
  await accept(request([2]));
  for (const version of ["2", "3"]) {
    next = await fixture.central.next();
    assert.equal(next.source_version, version);
    await fixture.central.sent(next.event_id, {
      partition: 0,
      baseOffset: version,
    });
  }
  assert.equal((await fixture.central.snapshot()).counts.queued, 0);
});

test("broker failure keeps a later version behind its predecessor, with a stable Kafka key and payload across retries", async () => {
  const source = request([1, 2]);
  await accept(source);
  await accept(request([1], b));
  const calls = [];
  let fail = true;
  fixture.runtime = new MessageRuntime(fixture.central, {
    clientFactory: () => ({
      producer: (options) => {
        assert.equal(options.maxInFlightRequests, 1);
        return {
          connect: async () => {},
          disconnect: async () => {},
          send: async (r) => {
            const payload = JSON.parse(r.messages[0].value);
            calls.push({ key: r.messages[0].key, payload });
            if (fail && payload.encounter_id === a.encounter_id)
              throw new Error("simulated broker failure");
            return [{ partition: 0, baseOffset: String(calls.length) }];
          },
        };
      },
    }),
  });
  await fixture.runtime.pump();
  assert.deepEqual(
    calls.map((c) => [c.payload.encounter_id, c.payload.version]),
    [
      ["encounter-a", "1"],
      ["encounter-b", "1"],
    ],
  );
  assert.equal((await rowFor(source.messages[1].id)).sent_at, null);
  fail = false;
  await fixture.runtime.setProducer(true);
  await fixture.runtime.pump();
  assert.deepEqual(calls[0], calls[2]);
  assert.equal(calls[3].payload.version, "2");
  assert.equal(calls[3].key, calls[0].key);
  assert.notEqual(calls[1].key, calls[0].key);
});

test("conflicting versions are rejected atomically, including concurrent submissions; new unsequenced requests are rejected", async () => {
  const results = await Promise.allSettled([
    accept(request([1])),
    accept(request([1])),
  ]);
  assert.equal(results.filter((r) => r.status === "fulfilled").length, 1);
  assert.equal(results.find((r) => r.status === "rejected").reason.status, 409);
  const conflict = request([2, 1]);
  await assert.rejects(accept(conflict), (error) => error.status === 409);
  assert.equal((await fixture.central.snapshot()).counts.created, 1);
  for (const bad of [
    undefined,
    0,
    "0",
    "01",
    "1.5",
    9007199254740993,
    "9223372036854775808",
  ]) {
    const input = request([2]);
    input.messages[0].version = bad;
    await assert.rejects(accept(input), (error) => error.status === 400);
  }
  await assert.rejects(
    accept({
      application_id: "demo-producer",
      request_id: randomUUID(),
      messages: [{ id: randomUUID(), text: "missing ordering fields" }],
    }),
    (error) => error.status === 400,
  );
});
