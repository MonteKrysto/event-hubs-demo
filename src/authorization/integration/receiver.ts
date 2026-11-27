import type { Queryable } from "../../infrastructure/postgres/database.js";

import type { ReceiptResult } from "./models.js";

import { simulated } from "./validation.js";
import { errorMessage } from "../../shared/errors.js";

import { isDeepStrictEqual } from "node:util";
import { validate } from "../domain/index.js";
import { DemoError } from "../demo/error.js";
import type { IntegrationDemo } from "./service.js";

export async function accept(
  integration: IntegrationDemo,
  client: Queryable,
  event: unknown,
  via: "webhook" | "api",
): Promise<ReceiptResult> {
  try {
    validate(event);
  } catch (error) {
    throw new DemoError(`Invalid authorization event: ${errorMessage(error)}`);
  }
  const scenario = (
    await client.query(
      `SELECT id FROM ui_scenarios WHERE
      identity->>'tenant_id'=$1 AND identity->>'source_account_id'=$2 AND identity->>'source_encounter_id'=$3`,
      [event.tenant_id, event.source_account_id, event.source_encounter_id],
    )
  ).rows[0];
  if (!scenario)
    throw new DemoError("The event does not match a known encounter.", 404);
  if (
    via === "webhook" &&
    !(await integration.state(client, scenario.id)).receiver_available
  )
    throw simulated("The webhook receiver is stopped for this encounter.");
  const inserted = await client.query(
    `INSERT INTO integration_inbox (event_id,scenario_id,event,received_via)
      VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING event_id`,
    [event.event_id, scenario.id, event, via],
  );
  if (!inserted.rowCount) {
    const old = (
      await client.query(
        "SELECT event FROM integration_inbox WHERE event_id=$1",
        [event.event_id],
      )
    ).rows[0];
    if (!old || !isDeepStrictEqual(old.event, event))
      throw new DemoError(
        "An event ID or revision was reused with conflicting data. Recovery has not advanced past it.",
        409,
      );
    await integration.activity(
      client,
      scenario.id,
      event.event_id,
      "duplicate",
      `Update ${event.source_sequence} arrived again through ${via === "api" ? "the API" : "a webhook"}. Duplicate ignored; one outgoing event kept.`,
    );
    return { result: "duplicate", event_id: event.event_id };
  }
  await client.query("INSERT INTO integration_outbox (event_id) VALUES ($1)", [
    event.event_id,
  ]);
  await integration.activity(
    client,
    scenario.id,
    event.event_id,
    via === "api" ? "api_recovered" : "webhook_received",
    `Update ${event.source_sequence} ${via === "api" ? "recovered through the Humata API" : "received by webhook"}. Saved with a pending outgoing event in one transaction.`,
  );
  return { result: "accepted", event_id: event.event_id };
}

export function receive(
  integration: IntegrationDemo,
  event: unknown,
): Promise<ReceiptResult> {
  return integration.history.transaction((client) =>
    integration.accept(client, event, "webhook"),
  );
}
