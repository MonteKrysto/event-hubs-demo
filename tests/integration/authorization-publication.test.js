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

test("a shared scenario survives reconnect and starting a new one isolates identity without deleting history", async () => {
  const first = await fixture.service.activeScenario();
  assert.equal((await fixture.service.activeScenario()).id, first.id);
  await fixture.service.send(first.id, { status: "required" });
  await receive(fixture.sent[0]);
  const next = await fixture.service.startScenario();
  assert.notEqual(
    next.identity.source_encounter_id,
    first.identity.source_encounter_id,
  );
  const snapshot = await fixture.service.snapshot();
  assert.equal(snapshot.scenario.id, next.id);
  assert.equal(snapshot.events.length, 0);
  assert.equal(snapshot.pull, null);
  assert.equal((await fixture.history.events()).length, 1);
});

test("publication acknowledgment cannot bypass Kafka ingestion or make Flow data appear", async () => {
  const current = await fixture.service.activeScenario();
  await fixture.service.send(current.id, approve);
  const snapshot = await fixture.service.snapshot();
  assert.equal(snapshot.publications[0].publication_state, "published");
  assert.equal(snapshot.events.length, 0);
  assert.equal(snapshot.pull, null);
  await fixture.service.pull(current.id);
  assert.equal(
    (await fixture.service.review(current.id)).decision.recommendation,
    "manual_review",
  );
});

test("bad approval details do not create or publish a partial event", async () => {
  const current = await fixture.service.activeScenario();
  for (const input of [
    { ...approve, authorization_number: "" },
    { ...approve, valid_from: "2026-11-01" },
    { ...approve, valid_to: "not-a-date" },
    { status: "invented" },
  ]) {
    await assert.rejects(fixture.service.send(current.id, input), {
      status: 400,
    });
  }
  assert.equal(fixture.sent.length, 0);
  assert.equal((await fixture.service.snapshot()).publications.length, 0);
});

test("concurrent actions have unique increasing source revisions", async () => {
  const current = await fixture.service.activeScenario();
  await Promise.all([
    fixture.service.send(current.id, { status: "required" }),
    fixture.service.send(current.id, { status: "submitted" }),
  ]);
  assert.deepEqual(
    fixture.sent.map((event) => event.source_sequence).sort(),
    [1, 2],
  );
  assert.equal(new Set(fixture.sent.map((event) => event.event_id)).size, 2);
});

test("an unconfirmed delivery remains visible and retries reuse the same event ID and revision", async () => {
  const current = await fixture.service.activeScenario();
  fixture.service.publisher = async () => {
    throw new Error("broker unavailable");
  };
  await assert.rejects(fixture.service.send(current.id, approve), {
    status: 502,
  });
  const failed = (await fixture.service.snapshot()).publications[0];
  assert.equal(failed.publication_state, "unconfirmed");
  fixture.service.publisher = async ([event]) => {
    fixture.sent.push(event);
    return [{ topic: "prior-authorization", partition: 0, offset: "5" }];
  };
  await fixture.service.retry(current.id, failed.event_id);
  assert.deepEqual(fixture.sent[0], failed.event);
  assert.equal((await fixture.service.snapshot()).publications.length, 1);
});

test("a missing broker acknowledgment never becomes a successful publication", async () => {
  const current = await fixture.service.activeScenario();
  fixture.service.publisher = async () => [];
  await assert.rejects(fixture.service.send(current.id, approve), {
    status: 502,
  });
  const snapshot = await fixture.service.snapshot();
  assert.equal(snapshot.publications[0].publication_state, "unconfirmed");
  assert.equal(snapshot.publications[0].acknowledgment, null);
});
