import { beforeEach, afterEach } from "node:test";
import { randomUUID } from "node:crypto";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import { MessageStore } from "../../dist/server/intake/postgres/store.js";
export function orderingFixture() {
  const fixture = { local: null, central: null, sender: null, runtime: null };
  beforeEach(async () => {
    fixture.local = await new AppStore({
      connectionString: process.env.DATABASE_URL,
      schema: `ordered_app_${randomUUID().replaceAll("-", "")}`,
    }).init();
    fixture.central = await new MessageStore({
      schema: `ordered_intake_${randomUUID().replaceAll("-", "")}`,
    }).init();
  });
  afterEach(async () => {
    await fixture.sender?.stop();
    fixture.sender = null;
    await fixture.runtime?.stop();
    fixture.runtime = null;
    for (const store of [fixture.local, fixture.central]) {
      await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
      await store.close();
    }
  });
  const a = { tenant_id: "customer-one", encounter_id: "encounter-a" },
    b = { ...a, encounter_id: "encounter-b" };
  return Object.assign(fixture, {
    a,
    b,
    request: (versions, identity = a, application_id = "demo-producer") => ({
      application_id,
      request_id: randomUUID(),
      messages: versions.map((version) => ({
        id: randomUUID(),
        text: `Update ${version}`,
        ...identity,
        version: String(version),
      })),
    }),
    accept: (r) => fixture.central.accept(r),
    receive: (groupId, message, offset = "0") =>
      fixture.central.receive(groupId, {
        topic: fixture.central.topic,
        partition: 0,
        message: {
          offset,
          key: Buffer.from(fixture.central.key(message)),
          value: Buffer.from(JSON.stringify(fixture.central.payload(message))),
        },
      }),
    rowFor: async (id) =>
      (
        await fixture.central.pool.query(
          "SELECT * FROM playground_messages WHERE event_id=$1",
          [id],
        )
      ).rows[0],
  });
}
