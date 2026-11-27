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

test("live ingestion does not change the last Flow pull and review uses only that snapshot", async () => {
  const current = await fixture.service.activeScenario();
  await fixture.service.send(current.id, approve);
  await receive(fixture.sent[0]);
  await fixture.service.pull(current.id);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "dispute_candidate",
  );
  await fixture.service.send(current.id, { status: "denied" });
  await receive(fixture.sent[1]);
  const before = await fixture.service.snapshot();
  assert.equal(before.events.length, 2);
  assert.equal(before.pull.events.length, 1);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "dispute_candidate",
  );
  await fixture.service.pull(current.id);
  assert.equal((await fixture.service.snapshot()).review, null);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "manual_review",
  );
});

test("review requires a pull and scenarios cannot borrow another encounter history", async () => {
  const old = await fixture.service.activeScenario();
  await fixture.service.send(old.id, approve);
  await receive(fixture.sent[0]);
  const current = await fixture.service.startScenario();
  await assert.rejects(fixture.service.review(current.id), { status: 409 });
  await fixture.service.pull(current.id);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "manual_review",
  );
});

test("approvals outside the claim service date are not dispute candidates", async () => {
  const current = await fixture.service.activeScenario();
  await fixture.service.send(current.id, {
    ...approve,
    valid_from: "2026-11-01",
    valid_to: "2026-11-30",
  });
  await receive(fixture.sent[0]);
  await fixture.service.pull(current.id);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "manual_review",
  );
});
