import { beforeEach, afterEach } from "node:test";
import { randomUUID } from "node:crypto";
import { AppStore } from "../../dist/server/producer/postgres/store.js";
import { ConsumerStore } from "../../dist/server/consumer/postgres/store.js";
import { testDatabaseUrl } from "./test-database.js";
import { OutboxPublisher } from "../../dist/server/producer/outbox-publisher.js";

export function directFixture() {
  const fixture = {
    local: null,
    inbox: null,
    publisher: null,
    packets: [],
    send: null,
    connect: null,
  };
  const factory = () => ({
    producer: () => ({
      connect: async () => fixture.connect?.(),
      disconnect: async () => {},
      send: async (request) => {
        fixture.packets.push(structuredClone(request));
        if (fixture.send) return fixture.send(request);
        return [
          {
            topicName: request.topic,
            partition: 0,
            baseOffset: String(fixture.packets.length - 1),
          },
        ];
      },
    }),
  });
  beforeEach(async () => {
    fixture.packets = [];
    fixture.send = null;
    fixture.connect = null;
    fixture.local = await new AppStore({
      connectionString: testDatabaseUrl(),
      schema: `direct_${randomUUID().replaceAll("-", "")}`,
    }).init();
    fixture.inbox = await new ConsumerStore({
      connectionString: testDatabaseUrl(),
      schema: `inbox_${randomUUID().replaceAll("-", "")}`,
    }).init();
    fixture.publisher = new OutboxPublisher(fixture.local, factory);
  });
  afterEach(async () => {
    await fixture.publisher?.stop();
    for (const store of [fixture.local, fixture.inbox]) {
      await store.pool.query(`DROP SCHEMA "${store.schema}" CASCADE`);
      await store.close();
    }
  });
  return Object.assign(fixture, {
    factory,
    snapshot: () => fixture.local.publicationSnapshot(),
    reopen: async () => {
      await fixture.publisher.stop();
      const schema = fixture.local.schema;
      await fixture.local.close();
      fixture.local = await new AppStore({
        connectionString: testDatabaseUrl(),
        schema,
      }).init();
      fixture.publisher = new OutboxPublisher(fixture.local, factory);
    },
  });
}
