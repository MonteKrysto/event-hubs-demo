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

test("sample encounters publish varied histories through the producer, preserve the active encounter, and can be selected independently", async () => {
  const original = await fixture.service.activeScenario();
  const result = await fixture.service.addSamples();
  assert.deepEqual(result, { encounters: 48, events_published: 126 });
  assert.equal(fixture.sent.length, 126);
  let state = await fixture.service.snapshot();
  assert.equal(state.scenario.id, original.id);
  assert.equal(state.encounters.length, 49);
  assert.equal(
    state.events.length,
    0,
    "publisher acknowledgment alone must never create received history",
  );
  assert.equal((await fixture.history.events()).length, 0);
  for (const event of fixture.sent) await receive(event);
  const cases = state.encounters.filter((row) => row.details.sample_key);
  const approval = cases.find(
    (row) => row.details.sample_key === "practice-v1-001",
  );
  const outside = cases.find(
    (row) => row.details.sample_key === "practice-v1-005",
  );
  const required = cases.find(
    (row) => row.details.sample_key === "practice-v1-002",
  );
  assert.equal(new Set(cases.map((row) => row.details.payer)).size, 4);
  assert.equal(new Set(cases.map((row) => row.details.procedure)).size, 6);
  assert.equal(cases.filter((row) => row.claim.status === "paid").length, 4);
  assert.equal(cases.filter((row) => row.claim.status === "pending").length, 4);
  for (const status of ["paid", "pending"]) {
    const current = cases.find((row) => row.claim.status === status);
    await fixture.service.selectScenario(current.id);
    await fixture.service.pull(current.id);
    await assert.rejects(fixture.service.review(current.id), { status: 409 });
    assert.equal((await fixture.service.snapshot()).review, null);
    assert.equal(
      (await fixture.service.snapshot()).scenario.claim.denial_reason,
      null,
    );
  }
  await fixture.service.selectScenario(approval.id);
  state = await fixture.service.snapshot();
  assert.equal(state.events.length, 4);
  assert.equal(
    state.pull,
    null,
    "selecting an encounter must not fabricate a Flow load",
  );
  await fixture.service.pull(approval.id);
  assert.equal(
    (await fixture.service.review(approval.id)).decision.recommendation,
    "dispute_candidate",
  );
  await fixture.service.selectScenario(outside.id);
  await fixture.service.pull(outside.id);
  assert.equal(
    (await fixture.service.review(outside.id)).decision.recommendation,
    "manual_review",
  );
  await fixture.service.selectScenario(required.id);
  await fixture.service.pull(required.id);
  assert.equal(
    (await fixture.service.review(required.id)).decision.status,
    "required",
  );
  assert.equal(
    (await fixture.service.snapshot()).scenario.claim.denial_reason,
    "missing_authorization",
  );
  await fixture.service.selectScenario(approval.id);
  assert.equal(
    (await fixture.service.snapshot()).review.decision.recommendation,
    "dispute_candidate",
  );
  assert.deepEqual(await fixture.service.addSamples(), {
    encounters: 48,
    events_published: 0,
  });
  assert.equal(
    fixture.sent.length,
    126,
    "adding the samples twice must not duplicate cases or decisions",
  );
  assert.equal((await fixture.service.snapshot()).scenario.id, approval.id);
  await assert.rejects(fixture.service.selectScenario(randomUUID()), {
    status: 404,
  });
});

test("sample preparation can resume a failed delivery using its original event instead of duplicating data", async () => {
  const original = await fixture.service.activeScenario();
  const publisher = fixture.service.publisher;
  fixture.service.publisher = async () => {
    throw new Error("broker unavailable");
  };
  await assert.rejects(fixture.service.addSamples(), { status: 502 });
  const attempts = (
    await fixture.history.pool.query("SELECT * FROM ui_publications")
  ).rows;
  assert.equal(attempts.length, 1);
  assert.equal(attempts[0].publication_state, "unconfirmed");
  fixture.service.publisher = publisher;
  await fixture.service.addSamples();
  assert.equal(fixture.sent[0].event_id, attempts[0].event_id);
  assert.equal(fixture.sent.length, 126);
  assert.equal((await fixture.service.snapshot()).scenario.id, original.id);
  assert.equal(
    (
      await fixture.history.pool.query(
        "SELECT COUNT(*)::int AS count FROM ui_scenarios",
      )
    ).rows[0].count,
    49,
  );
});
