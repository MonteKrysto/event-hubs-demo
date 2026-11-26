import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { AppStore, AppSender } from "../src/app-outbox.js";
import { MessageStore } from "../src/playground-store.js";
import { MessageRuntime } from "../src/playground-runtime.js";
import { orderingKey } from "../src/message-ordering.js";

const a = { tenant_id: "customer-one", encounter_id: "encounter-a" };
const b = { ...a, encounter_id: "encounter-b" };
const request = (versions, identity = a, application_id = "demo-producer") => ({
  application_id,
  request_id: randomUUID(),
  messages: versions.map((version) => ({
    id: randomUUID(),
    text: `Update ${version}`,
    ...identity,
    version: String(version),
  })),
});
let local, central, sender, runtime;
beforeEach(async () => {
  local = await new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema: `ordered_app_${randomUUID().replaceAll("-", "")}`,
  }).init();
  central = await new MessageStore({
    schema: `ordered_intake_${randomUUID().replaceAll("-", "")}`,
  }).init();
});
afterEach(async () => {
  await sender?.stop();
  sender = null;
  await runtime?.stop();
  runtime = null;
  for (const store of [local, central]) {
    await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
    await store.close();
  }
});
const accept = async (r) => central.accept(r);
async function receive(groupId, message, offset = "0") {
  return central.receive(groupId, {
    topic: central.topic,
    partition: 0,
    message: {
      offset,
      key: Buffer.from(central.key(message)),
      value: Buffer.from(JSON.stringify(central.payload(message))),
    },
  });
}
async function rowFor(id) {
  return (
    await central.pool.query(
      "SELECT * FROM playground_messages WHERE event_id=$1",
      [id],
    )
  ).rows[0];
}

test("concurrent application saves allocate contiguous encounter versions; retries and rolled-back saves consume no version", async () => {
  const id = randomUUID();
  await Promise.all([
    local.enqueue(1, id, a),
    local.enqueue(1, id, a),
    ...Array.from({ length: 5 }, () => local.enqueue(1, randomUUID(), a)),
  ]);
  assert.deepEqual(
    (
      await local.pool.query(
        "SELECT source_version FROM app_messages ORDER BY source_version",
      )
    ).rows.map((row) => row.source_version),
    ["1", "2", "3", "4", "5", "6"],
  );
  await local.pool.query(
    `CREATE FUNCTION fail_save() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'save failed'; END $$`,
  );
  await local.pool.query(
    "CREATE TRIGGER fail_save BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION fail_save()",
  );
  await assert.rejects(local.enqueue(1, randomUUID(), a), /save failed/);
  await local.pool.query("DROP TRIGGER fail_save ON app_messages");
  assert.equal((await local.enqueue(1, randomUUID(), a)).first_version, "7");
  assert.equal((await local.enqueue(100, randomUUID(), a)).last_version, "107");
  assert.equal((await local.enqueue(1, randomUUID(), b)).first_version, "1");
  await assert.rejects(
    local.enqueue(1, id, b),
    (error) => error.status === 409,
  );
});

test("a failed local handoff blocks only that encounter; restart retries the same event before its successor", async () => {
  await local.enqueue(1, randomUUID(), a);
  await local.enqueue(1, randomUUID(), a);
  await local.enqueue(1, randomUUID(), b);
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
  sender = new AppSender(local, client);
  await sender.pump();
  assert.deepEqual(
    calls.map((r) => [r.messages[0].encounter_id, r.messages[0].version]),
    [
      ["encounter-a", "1"],
      ["encounter-b", "1"],
    ],
  );
  assert.equal((await local.snapshot()).counts.pending, 2);
  const schema = local.schema;
  await sender.stop();
  await local.close();
  local = await new AppStore({
    connectionString: process.env.DATABASE_URL,
    schema,
  }).init();
  sender = new AppSender(local, client);
  fail = false;
  await sender.setEnabled(true);
  await sender.pump();
  assert.deepEqual(calls[0], calls[2]);
  assert.equal(calls[3].messages[0].version, "2");
  assert.equal((await local.snapshot()).counts.pending, 0);
});

test("intake can accept shuffled versions but publishes only contiguous source versions; other encounters proceed", async () => {
  const shuffled = request([3, 1]);
  await accept(shuffled);
  await accept(request([1], b));
  let next = await central.next();
  assert.equal(next.source_version, "1");
  await central.sent(next.event_id, { partition: 0, baseOffset: "0" });
  next = await central.next();
  assert.equal(next.encounter_id, b.encounter_id);
  await central.sent(next.event_id, { partition: 1, baseOffset: "0" });
  assert.equal(await central.next(), null);
  const gap = (await central.snapshot()).ordering.find(
    (s) => s.encounter_id === a.encounter_id,
  );
  assert.equal(gap.expected_version, "2");
  assert.equal(gap.next_queued_version, "3");
  await assert.rejects(
    central.sent(shuffled.messages[0].id, { partition: 0, baseOffset: "1" }),
    /predecessor/,
  );
  await accept(request([2]));
  for (const version of ["2", "3"]) {
    next = await central.next();
    assert.equal(next.source_version, version);
    await central.sent(next.event_id, { partition: 0, baseOffset: version });
  }
  assert.equal((await central.snapshot()).counts.queued, 0);
});

test("broker failure keeps a later version behind its predecessor, with a stable Kafka key and payload across retries", async () => {
  const source = request([1, 2]);
  await accept(source);
  await accept(request([1], b));
  const calls = [];
  let fail = true;
  runtime = new MessageRuntime(central, {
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
  await runtime.pump();
  assert.deepEqual(
    calls.map((c) => [c.payload.encounter_id, c.payload.version]),
    [
      ["encounter-a", "1"],
      ["encounter-b", "1"],
    ],
  );
  assert.equal((await rowFor(source.messages[1].id)).sent_at, null);
  fail = false;
  await runtime.setProducer(true);
  await runtime.pump();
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
  assert.equal((await central.snapshot()).counts.created, 1);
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

test("each consumer durably buffers gaps, applies a contiguous sequence after recovery, and ignores old duplicates", async () => {
  const input = request([1, 2, 3]);
  await accept(input);
  const rows = await Promise.all(input.messages.map((m) => rowFor(m.id)));
  const [g, h] = await central.groups();
  await receive(g.group_id, rows[2], "3");
  let state = await central.snapshot();
  assert.equal(state.groups[0].received, 0);
  assert.equal(state.groups[0].buffered, 1);
  assert.equal(state.groups[0].streams[0].last_version, "0");
  const other = request([1], b);
  await accept(other);
  await receive(g.group_id, await rowFor(other.messages[0].id), "4");
  assert.equal(
    (await central.snapshot()).groups[0].received,
    1,
    "a gap does not stop another encounter",
  );
  const reopened = await new MessageStore({ schema: central.schema }).init();
  try {
    assert.equal((await reopened.snapshot()).groups[0].buffered, 1);
  } finally {
    await reopened.close();
  }
  await receive(g.group_id, rows[0], "5");
  assert.equal(
    (await central.snapshot()).groups[0].streams.find(
      (s) => s.encounter_id === a.encounter_id,
    ).last_version,
    "1",
  );
  await receive(g.group_id, rows[1], "6");
  const applied = (
    await central.pool.query(
      "SELECT source_version,applied_at FROM playground_received WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 ORDER BY applied_order",
      [central.topic, g.group_id, rows[0].ordering_key],
    )
  ).rows;
  assert.deepEqual(
    applied.map((r) => r.source_version),
    ["1", "2", "3"],
  );
  await receive(g.group_id, rows[1], "7");
  assert.deepEqual(
    (
      await central.pool.query(
        "SELECT source_version,applied_at FROM playground_received WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 ORDER BY applied_order",
        [central.topic, g.group_id, rows[0].ordering_key],
      )
    ).rows,
    applied,
  );
  assert.equal((await central.snapshot()).groups[1].received, 0);
  for (const row of rows) await receive(h.group_id, row);
  state = await central.snapshot();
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
  const [g] = await central.groups();
  await receive(g.group_id, rows[2]);
  await receive(g.group_id, rows[0]);
  await central.pool
    .query(`CREATE FUNCTION fail_apply() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    IF NEW.source_version=3 AND NEW.applied_at IS NOT NULL THEN RAISE EXCEPTION 'business update failed'; END IF; RETURN NEW; END $$`);
  await central.pool.query(
    "CREATE TRIGGER fail_apply BEFORE UPDATE ON playground_received FOR EACH ROW EXECUTE FUNCTION fail_apply()",
  );
  await assert.rejects(receive(g.group_id, rows[1]), /business update failed/);
  let state = await central.snapshot();
  assert.equal(state.groups[0].received, 1);
  assert.equal(state.groups[0].buffered, 1);
  assert.equal(state.groups[0].streams[0].last_version, "1");
  await central.pool.query("DROP TRIGGER fail_apply ON playground_received");
  await receive(g.group_id, rows[1]);
  assert.equal((await central.snapshot()).groups[0].received, 3);
});

test("consumer validates the Kafka key and commits only after a gap is durably stored", async () => {
  const r = request([3]);
  await accept(r);
  const row = await rowFor(r.messages[0].id);
  const [g] = await central.groups();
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
      assert.equal((await central.snapshot()).groups[0].buffered, 1);
      committed = offsets[0].offset;
    },
    stop: async () => {},
    disconnect: async () => {},
  };
  runtime = new MessageRuntime(central, {
    clientFactory: () => ({ consumer: () => fake }),
  });
  const group = { ...g, client: null };
  runtime.groups.set(g.group_id, group);
  await runtime.connectGroup(group);
  const message = {
    offset: "9007199254740993",
    key: Buffer.from(central.key(row)),
    value: Buffer.from(JSON.stringify(central.payload(row))),
  };
  const batch = {
    batch: { topic: central.topic, partition: 0, messages: [message] },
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
  await local.pool.query(
    "INSERT INTO app_streams(application_id,tenant_id,encounter_id,last_version) VALUES($1,$2,$3,$4)",
    [local.applicationId, a.tenant_id, a.encounter_id, "9007199254740992"],
  );
  const saved = await local.enqueue(1, randomUUID(), a);
  assert.equal(saved.first_version, "9007199254740993");
  const queued = await local.next();
  await accept(queued.payload);
  await central.pool.query(
    "UPDATE playground_streams SET published_version=$1 WHERE ordering_key=$2",
    ["9007199254740992", queued.ordering_key],
  );
  const row = await central.next();
  assert.equal(central.payload(row).version, "9007199254740993");
  await central.sent(row.event_id, { partition: 0, baseOffset: "0" });
  const [g] = await central.groups();
  await central.pool.query(
    "INSERT INTO playground_consumer_streams(topic,group_id,ordering_key,last_version) VALUES($1,$2,$3,$4)",
    [central.topic, g.group_id, queued.ordering_key, "9007199254740992"],
  );
  await receive(g.group_id, row);
  assert.equal(
    (await central.snapshot()).groups[0].streams[0].last_version,
    "9007199254740993",
  );
  await accept(request([1], a, "other-app"));
  await accept(request([1], { ...a, tenant_id: "other-customer" }));
  assert.equal((await central.snapshot()).ordering.length, 3);
  assert.notEqual(orderingKey("other-app", a), queued.ordering_key);
});
