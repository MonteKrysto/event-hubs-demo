import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { directFixture } from "../helpers/direct-fixture.js";
const f = directFixture();
const a = { tenant_id: "customer-one", encounter_id: "encounter-a" },
  b = { ...a, encounter_id: "encounter-b" };
test("concurrent application saves allocate contiguous encounter versions; retries and rolled-back saves consume no version", async () => {
  const id = randomUUID();
  await Promise.all([
    f.local.enqueue(1, id, a),
    f.local.enqueue(1, id, a),
    ...Array.from({ length: 5 }, () => f.local.enqueue(1, randomUUID(), a)),
  ]);
  assert.deepEqual(
    (
      await f.local.pool.query(
        "SELECT source_version FROM app_messages ORDER BY source_version",
      )
    ).rows.map((row) => row.source_version),
    ["1", "2", "3", "4", "5", "6"],
  );
  await f.local.pool.query(
    `CREATE FUNCTION fail_save() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'save failed'; END $$`,
  );
  await f.local.pool.query(
    "CREATE TRIGGER fail_save BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION fail_save()",
  );
  await assert.rejects(f.local.enqueue(1, randomUUID(), a), /save failed/);
  await f.local.pool.query("DROP TRIGGER fail_save ON app_messages");
  assert.equal((await f.local.enqueue(1, randomUUID(), a)).first_version, "7");
  assert.equal(
    (await f.local.enqueue(100, randomUUID(), a)).last_version,
    "107",
  );
  assert.equal((await f.local.enqueue(1, randomUUID(), b)).first_version, "1");
  await assert.rejects(
    f.local.enqueue(1, id, b),
    (error) => error.status === 409,
  );
});

test("source versions and broker offsets retain full 64-bit precision", async () => {
  await f.local.pool.query(
    "INSERT INTO app_streams(application_id,tenant_id,encounter_id,last_version,published_version) VALUES($1,$2,$3,$4,$4)",
    [f.local.applicationId, a.tenant_id, a.encounter_id, "9007199254740992"],
  );
  const saved = await f.local.enqueue(1, undefined, a);
  assert.equal(saved.first_version, "9007199254740993");
  await f.publisher.pump();
  assert.equal(
    JSON.parse(f.packets[0].messages[0].value).version,
    "9007199254740993",
  );
  assert.equal(
    (await f.local.pool.query("SELECT published_version FROM app_streams"))
      .rows[0].published_version,
    "9007199254740993",
  );
});
test("business records, source version and outbox all roll back when a batch insert fails", async () => {
  await f.local.pool.query(
    `CREATE FUNCTION reject_second() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF (SELECT count(*) FROM app_messages)>=1 THEN RAISE EXCEPTION 'local save failed'; END IF; RETURN NEW; END $$`,
  );
  await f.local.pool.query(
    "CREATE TRIGGER reject_second BEFORE INSERT ON app_messages FOR EACH ROW EXECUTE FUNCTION reject_second()",
  );
  await assert.rejects(f.local.enqueue(100, undefined, a), /local save failed/);
  for (const table of ["app_messages", "app_outbox", "app_streams"])
    assert.equal(
      (await f.local.pool.query(`SELECT COUNT(*)::int AS n FROM ${table}`))
        .rows[0].n,
      0,
    );
});
