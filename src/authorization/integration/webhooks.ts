import type { Queryable } from "../../infrastructure/postgres/database.js";
import type { AuthEvent } from "../models.js";

import { errorMessage } from "../../shared/errors.js";
import { createHmac, randomUUID, timingSafeEqual } from "node:crypto";

import { DemoError } from "../demo/error.js";
import type { IntegrationDemo } from "./service.js";

export function signature(integration: IntegrationDemo, raw: string | Buffer) {
  return createHmac("sha256", integration.webhookSecret)
    .update(raw)
    .digest("hex");
}

export function verify(
  integration: IntegrationDemo,
  raw: unknown,
  supplied: unknown,
) {
  return (
    Buffer.isBuffer(raw) &&
    typeof supplied === "string" &&
    /^[a-f0-9]{64}$/.test(supplied) &&
    timingSafeEqual(
      Buffer.from(integration.signature(raw), "hex"),
      Buffer.from(supplied, "hex"),
    )
  );
}

export async function queueWebhook(
  integration: IntegrationDemo,
  client: Queryable,
  id: string,
  event: AuthEvent,
) {
  const state = await integration.state(client, id, true);
  const skipped = state.skip_next_webhook;
  await client.query(
    "INSERT INTO integration_webhooks (event_id,state) VALUES ($1,$2)",
    [event.event_id, skipped ? "skipped" : "queued"],
  );
  if (skipped)
    await client.query(
      "UPDATE integration_state SET skip_next_webhook=FALSE WHERE scenario_id=$1",
      [id],
    );
  await integration.activity(
    client,
    id,
    event.event_id,
    skipped ? "webhook_skipped" : "source_saved",
    skipped
      ? `Update ${event.source_sequence} saved in Humata. Its webhook was deliberately skipped; recover it through the API.`
      : `Update ${event.source_sequence} saved in Humata and queued for webhook delivery.`,
  );
}

export async function replay(
  integration: IntegrationDemo,
  id: string,
  eventId: string,
) {
  await integration.service.getScenario(integration.history.pool, id);
  const result = await integration.history.pool.query(
    "SELECT event_id FROM ui_publications WHERE scenario_id=$1 AND event_id=$2",
    [id, eventId],
  );
  if (!result.rowCount)
    throw new DemoError("This event could not be found.", 404);
  await integration.history.pool.query(
    "INSERT INTO integration_webhooks (event_id,state) VALUES ($1,'queued') ON CONFLICT DO NOTHING",
    [eventId],
  );
  return integration.deliverWebhook(eventId, true);
}

export async function deliverWebhook(
  integration: IntegrationDemo,
  eventId: string,
  replay = false,
) {
  const token = randomUUID();
  const job = (
    await integration.history.pool.query(
      `
      UPDATE integration_webhooks SET lease_token=$2,lease_until=clock_timestamp()+interval '30 seconds',attempts=attempts+1
      WHERE event_id=$1 AND (lease_until IS NULL OR lease_until<clock_timestamp())
        AND ($3 OR (state IN ('queued','failed') AND next_attempt_at<=clock_timestamp())) RETURNING *`,
      [eventId, token, replay],
    )
  ).rows[0];
  if (!job) return { result: "not_due" };
  const source = (
    await integration.history.pool.query(
      "SELECT * FROM ui_publications WHERE event_id=$1",
      [eventId],
    )
  ).rows[0];
  let response: Response, result: unknown, error: unknown;
  try {
    const raw = JSON.stringify(source.event);
    response = await integration.fetch(
      `${integration.baseUrl}/api/integration/webhook`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "x-demo-signature": integration.signature(raw),
        },
        body: raw,
        signal: AbortSignal.timeout(5000),
      },
    );
    if (!response.ok)
      throw new Error(`Webhook receiver returned HTTP ${response.status}.`);
    result = await response.json();
  } catch (failure) {
    error = failure;
  }
  await integration.history.transaction(async (client) => {
    const updated = await client.query(
      `UPDATE integration_webhooks SET
        state=CASE WHEN state='delivered' THEN state ELSE $3 END,last_error=$4,
        next_attempt_at=clock_timestamp()+($5 * interval '1 second'),lease_token=NULL,lease_until=NULL
        WHERE event_id=$1 AND lease_token=$2 RETURNING event_id`,
      [
        eventId,
        token,
        error ? "failed" : "delivered",
        (error ? errorMessage(error) : null) || null,
        Math.min(60, 15 * 2 ** Math.min(job.attempts - 1, 3)),
      ],
    );
    if (updated.rowCount && error)
      await integration.activity(
        client,
        source.scenario_id,
        eventId,
        "webhook_failed",
        `Update ${source.source_sequence}: ${errorMessage(error)} Humata will retry the same event.`,
      );
  });
  return error ? { result: "failed", error: errorMessage(error) } : result;
}
