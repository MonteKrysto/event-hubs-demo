import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { once } from "node:events";
import { History } from "../../dist/server/authorization/postgres/history.js";
import { DemoService } from "../../dist/server/authorization/demo/service.js";
import { createWebApp } from "../../dist/server/authorization/http/app.js";
import {
  eventKey,
  scenario,
} from "../../dist/server/authorization/domain/index.js";

import { authorizationFixture } from "../helpers/authorization-fixture.js";
const fixture = authorizationFixture();
const { approve, receive } = fixture;

test("new evidence previews match each immutable decision and cannot be borrowed by another scenario", async () => {
  const current = await fixture.service.activeScenario();
  await fixture.service.send(current.id, {
    ...approve,
    authorization_number: "AUTH-CUSTOM",
    valid_from: "2026-10-10",
    valid_to: "2026-10-20",
  });
  await receive(fixture.sent[0]);
  const approval = await fixture.service.evidence(
    current.id,
    fixture.sent[0].event_id,
  );
  assert.equal(approval.kind, "decision-document");
  assert.match(approval.content, /AUTH-CUSTOM/);
  assert.match(approval.content, /2026-10-10 through 2026-10-20/);
  assert.equal(
    createHash("sha256").update(approval.content).digest("hex"),
    fixture.sent[0].evidence.sha256,
  );
  await fixture.service.send(current.id, { status: "denied" });
  await receive(fixture.sent[1]);
  const denial = await fixture.service.evidence(
    current.id,
    fixture.sent[1].event_id,
  );
  assert.match(denial.content, /decision: denied/);
  assert.match(denial.content, /does not grant an authorization/);
  assert.doesNotMatch(denial.content, /AUTH-CUSTOM|Coverage:/);
  assert.notEqual(fixture.sent[0].evidence.uri, fixture.sent[1].evidence.uri);
  await fixture.service.retry(current.id, fixture.sent[0].event_id);
  assert.deepEqual(
    await fixture.service.evidence(current.id, fixture.sent[0].event_id),
    approval,
  );
  const next = await fixture.service.startScenario();
  await assert.rejects(
    fixture.service.evidence(next.id, fixture.sent[0].event_id),
    {
      status: 404,
    },
  );
  await assert.rejects(fixture.service.evidence(current.id, "invalid"), {
    status: 400,
  });
});

test("legacy evidence retains its original content and is explicitly identified as a reused fixture", async () => {
  const current = await fixture.service.activeScenario();
  const legacy = { ...scenario()[0], ...current.identity };
  delete legacy.account_id;
  delete legacy.encounter_id;
  await receive(legacy);
  const evidence = await fixture.service.evidence(current.id, legacy.event_id);
  assert.equal(evidence.kind, "legacy-fixture");
  assert.equal(evidence.status, "required");
  assert.equal(
    evidence.content,
    readFileSync(
      new URL("../../fixtures/evidence.txt", import.meta.url),
      "utf8",
    ),
  );
  assert.equal(
    (await fixture.service.snapshot()).events[0].payload.evidence.sha256,
    legacy.evidence.sha256,
  );
});

test("HTTP actions enforce JSON, reject unknown scenarios, and stream live state", async () => {
  const web = createWebApp(fixture.service);
  const server = web.app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const base = `http://127.0.0.1:${server.address().port}`;
  try {
    assert.equal(
      (await fetch(`${base}/api/scenarios`, { method: "POST", body: "{}" }))
        .status,
      415,
    );
    assert.equal(
      (
        await fetch(`${base}/api/scenarios`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Origin: "https://unrelated.example",
          },
          body: "{}",
        })
      ).status,
      403,
    );
    assert.equal(
      (
        await fetch(`${base}/api/scenarios`, {
          method: "POST",
          headers: { "Content-Type": "application/json", Origin: "malformed" },
          body: "{}",
        })
      ).status,
      403,
    );
    const state = await (await fetch(`${base}/api/state`)).json();
    assert.match(state.instance_id, /^[a-f0-9-]{36}$/);
    const next = await (await fetch(`${base}/api/state`)).json();
    assert.equal(next.instance_id, state.instance_id);
    assert.ok(next.revision > state.revision);
    await fixture.service.send(state.scenario.id, approve);
    await receive(fixture.sent[0]);
    const evidenceResponse = await fetch(
      `${base}/api/scenarios/${state.scenario.id}/events/${fixture.sent[0].event_id}/evidence`,
    );
    assert.equal(evidenceResponse.status, 200);
    const document = await evidenceResponse.json();
    assert.equal(document.kind, "decision-document");
    assert.match(document.content, /AUTH-UI-001/);
    assert.equal(
      (
        await fetch(
          `${base}/api/scenarios/${state.scenario.id}/events/${randomUUID()}/evidence`,
        )
      ).status,
      404,
    );
    const missing = await fetch(`${base}/api/scenarios/${randomUUID()}/pull`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    });
    assert.equal(missing.status, 404);
    const controller = new AbortController();
    const stream = await fetch(`${base}/api/stream`, {
      signal: controller.signal,
    });
    assert.match(stream.headers.get("content-type"), /text\/event-stream/);
    const reader = stream.body.getReader();
    const chunk = new TextDecoder().decode((await reader.read()).value);
    assert.match(chunk, /event: state/);
    assert.ok(chunk.includes(state.scenario.id));
    controller.abort();
    await reader.cancel().catch(() => {});
  } finally {
    web.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});
