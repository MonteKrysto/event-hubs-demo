import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { directFixture } from "../helpers/direct-fixture.js";
import { consumerSnapshot } from "../../dist/server/consumer/postgres/snapshot.js";
const f = directFixture();
test("consumer cleanup preserves legacy inbox payloads, source attribution, group controls and encounter progress", async () => {
  const [a, b] = await f.inbox.groups();
  await f.inbox.setGroup(b.group_id, false);
  const id = randomUUID();
  const payload = {
    id,
    number: "42",
    text: "Earlier event",
    created_at: "2026-10-01T00:00:00Z",
  };
  await f.inbox.receive(a.group_id, {
    topic: f.inbox.topic,
    partition: 1,
    message: {
      offset: "9007199254740993",
      key: null,
      value: Buffer.from(JSON.stringify(payload)),
    },
  });
  const before = (await f.inbox.pool.query("SELECT * FROM consumer_inbox"))
    .rows[0];
  await f.inbox.pool
    .query(`ALTER TABLE consumer_inbox DROP COLUMN source_application_id;
 ALTER TABLE consumer_inbox RENAME TO playground_received;
 ALTER TABLE consumer_streams RENAME TO playground_consumer_streams;
 ALTER TABLE consumer_groups RENAME TO playground_groups;
 ALTER SEQUENCE consumer_apply_order RENAME TO playground_apply_order;
 CREATE TABLE playground_controls(topic text PRIMARY KEY);
 CREATE TABLE playground_messages(event_id uuid PRIMARY KEY,topic text,application_id text,sent_at timestamptz);
 CREATE TABLE intake_requests(id integer);
 CREATE TABLE intake_imports(id integer);
 CREATE TABLE playground_streams(id integer);`);
  await f.inbox.pool.query(
    "INSERT INTO playground_messages VALUES($1,$2,$3,clock_timestamp())",
    [id, f.inbox.topic, "earlier-source"],
  );
  await f.inbox.init();
  const after = (await f.inbox.pool.query("SELECT * FROM consumer_inbox"))
    .rows[0];
  assert.deepEqual(
    { ...after, source_application_id: undefined },
    { ...before, source_application_id: undefined },
  );
  assert.equal(after.source_application_id, "earlier-source");
  assert.equal(
    (await consumerSnapshot(f.inbox)).groups[0].application_counts[
      "earlier-source"
    ],
    1,
  );
  assert.equal((await f.inbox.groups())[1].enabled, false);
  assert.equal(
    (
      await f.inbox.pool.query(
        "SELECT COUNT(*)::int AS n FROM pg_tables WHERE schemaname=current_schema() AND (tablename LIKE 'playground_%' OR tablename LIKE 'intake_%')",
      )
    ).rows[0].n,
    0,
  );
  await f.inbox.init();
  assert.equal(
    (await f.inbox.pool.query("SELECT COUNT(*)::int AS n FROM consumer_inbox"))
      .rows[0].n,
    1,
  );
});
test("cleanup refuses to drop an old publishing queue with unconfirmed events", async () => {
  await f.inbox.pool.query(
    "CREATE TABLE playground_messages(event_id uuid PRIMARY KEY,sent_at timestamptz)",
  );
  await f.inbox.pool.query(
    "INSERT INTO playground_messages(event_id) VALUES($1)",
    [randomUUID()],
  );
  await assert.rejects(f.inbox.init(), /pending events/);
  assert.equal(
    (
      await f.inbox.pool.query(
        "SELECT COUNT(*)::int AS n FROM playground_messages",
      )
    ).rows[0].n,
    1,
  );
});
test("producer cleanup removes only retired handoff metadata while preserving its pending event and immutable batch", async () => {
  await f.local.enqueue(1);
  const before = (await f.local.pool.query("SELECT * FROM app_messages")).rows;
  const payload = (await f.local.pool.query("SELECT payload FROM app_outbox"))
    .rows[0].payload;
  await f.local.pool
    .query(`ALTER TABLE app_outbox ADD COLUMN handed_off_at timestamptz;
 ALTER TABLE app_outbox ADD COLUMN attempts integer;
 ALTER TABLE app_outbox ADD COLUMN last_error text;
 ALTER TABLE app_outbox ADD COLUMN next_attempt_at timestamptz;
 UPDATE app_outbox SET handed_off_at=clock_timestamp();
 CREATE TABLE app_migrations(name text PRIMARY KEY);
 INSERT INTO app_migrations VALUES('direct-kafka-v1');`);
  await f.local.init();
  assert.deepEqual(
    (await f.local.pool.query("SELECT * FROM app_messages")).rows,
    before,
  );
  assert.deepEqual(
    (await f.local.pool.query("SELECT payload FROM app_outbox")).rows[0]
      .payload,
    payload,
  );
  assert.equal((await f.snapshot()).counts.pending, 1);
  assert.equal(
    (
      await f.local.pool.query(
        "SELECT COUNT(*)::int AS n FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='app_outbox' AND column_name IN ('handed_off_at','attempts','last_error','next_attempt_at')",
      )
    ).rows[0].n,
    0,
  );
  assert.equal(
    (await f.local.pool.query("SELECT to_regclass('app_migrations') AS name"))
      .rows[0].name,
    null,
  );
});
test("producer cleanup refuses an unfinished direct-publication upgrade", async () => {
  await f.local.enqueue(1);
  await f.local.pool.query(
    "ALTER TABLE app_outbox ADD COLUMN handed_off_at timestamptz; UPDATE app_outbox SET handed_off_at=clock_timestamp()",
  );
  await assert.rejects(f.local.init(), /Complete the direct Kafka migration/);
  assert.equal(
    (await f.local.pool.query("SELECT COUNT(*)::int AS n FROM app_outbox"))
      .rows[0].n,
    1,
  );
});
