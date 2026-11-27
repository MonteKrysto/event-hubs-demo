import { beforeEach, afterEach } from "node:test";
import { randomUUID } from "node:crypto";
import { History } from "../../dist/server/authorization/postgres/history.js";
import { DemoService } from "../../dist/server/authorization/demo/service.js";
import { eventKey } from "../../dist/server/authorization/domain/index.js";
export function authorizationFixture() {
  const state = { history: null, service: null, schema: null, sent: [] };
  beforeEach(async () => {
    state.schema = `webtest_${randomUUID().replaceAll("-", "")}`;
    state.history = await new History({ schema: state.schema }).init();
    state.sent = [];
    state.service = new DemoService(state.history, async ([event]) => {
      state.sent.push(event);
      return [
        {
          topic: "prior-authorization",
          partition: 0,
          offset: String(state.sent.length),
        },
      ];
    });
  });
  afterEach(async () => {
    await state.history.pool.query(`DROP SCHEMA "${state.schema}" CASCADE`);
    await state.history.close();
  });
  return {
    // The receiver observes the current fixture after each test's fresh database setup.
    get history() {
      return state.history;
    },
    get service() {
      return state.service;
    },
    get schema() {
      return state.schema;
    },
    get sent() {
      return state.sent;
    },
    approve: {
      status: "approved",
      authorization_number: "AUTH-UI-001",
      valid_from: "2026-10-01",
      valid_to: "2026-10-31",
    },
    receive: (event) =>
      state.history.ingest(
        Buffer.from(JSON.stringify(event)),
        Buffer.from(eventKey(event)),
        {
          topic: "prior-authorization",
          partition: 0,
          offset: String(state.sent.length),
        },
      ),
  };
}
