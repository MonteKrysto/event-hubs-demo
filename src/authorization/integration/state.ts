import type { Queryable } from "../../infrastructure/postgres/database.js";

import type { IntegrationState } from "./models.js";
import { defaults } from "./models.js";

import { DemoError } from "../demo/error.js";
import type { IntegrationDemo } from "./service.js";

export async function state(
  client: Queryable,
  id: string,
  lock = false,
): Promise<IntegrationState> {
  if (lock)
    await client.query(
      "INSERT INTO integration_state (scenario_id) VALUES ($1) ON CONFLICT DO NOTHING",
      [id],
    );
  return (
    (
      await client.query<IntegrationState>(
        `SELECT * FROM integration_state WHERE scenario_id=$1${lock ? " FOR UPDATE" : ""}`,
        [id],
      )
    ).rows[0] || { ...defaults, scenario_id: id }
  );
}

export function activity(
  client: Queryable,
  id: string,
  eventId: string | null,
  kind: string,
  message: string,
) {
  return client.query(
    "INSERT INTO integration_activity (scenario_id,event_id,kind,message) VALUES ($1,$2,$3,$4)",
    [id, eventId, kind, message],
  );
}

export async function controls(
  integration: IntegrationDemo,
  id: string,
  input: unknown,
) {
  const keys = Object.keys(input as Record<string, unknown>);
  const allowed = [
    "receiver_available",
    "publisher_paused",
    "api_available",
    "skip_next_webhook",
    "automatic_recovery",
  ];
  if (
    !keys.length ||
    keys.some(
      (key) =>
        !allowed.includes(key) ||
        typeof (input as Record<string, unknown>)[key] !== "boolean",
    )
  )
    throw new DemoError("Choose a supported delivery control.");
  return integration.history.transaction(async (client) => {
    await integration.service.getScenario(client, id, true);
    await integration.state(client, id, true);
    // Column names come exclusively from the fixed allowlist above.
    await client.query(
      `UPDATE integration_state SET ${keys.map((key, i) => `${key}=$${i + 2}`).join(",")} WHERE scenario_id=$1`,
      [id, ...keys.map((key) => (input as Record<string, unknown>)[key])],
    );
    if ((input as Record<string, unknown>).receiver_available === true)
      await client.query(
        "UPDATE integration_webhooks w SET next_attempt_at=clock_timestamp() FROM ui_publications p WHERE w.event_id=p.event_id AND p.scenario_id=$1 AND w.state='failed'",
        [id],
      );
    await integration.activity(
      client,
      id,
      null,
      "controls",
      "Delivery settings changed for this encounter.",
    );
    return integration.state(client, id);
  });
}

export async function snapshot(
  integration: IntegrationDemo,
  client: Queryable,
  id: string,
) {
  const settings = await integration.state(client, id);
  const stats = (
    await client.query(
      `SELECT
      (SELECT COUNT(*)::int FROM integration_inbox WHERE scenario_id=$1) AS received,
      (SELECT COUNT(*)::int FROM integration_inbox WHERE scenario_id=$1 AND received_via='api') AS recovered,
      (SELECT COUNT(*)::int FROM integration_activity WHERE scenario_id=$1 AND kind='duplicate') AS duplicates,
      (SELECT COUNT(*)::int FROM integration_outbox o JOIN integration_inbox i USING(event_id) WHERE i.scenario_id=$1 AND o.state='pending') AS pending,
      (SELECT COUNT(*)::int FROM ui_publications p WHERE scenario_id=$1 AND NOT EXISTS(SELECT 1 FROM integration_inbox i WHERE i.event_id=p.event_id)
        AND NOT EXISTS(SELECT 1 FROM events e WHERE e.event_id=p.event_id)) AS missing`,
      [id],
    )
  ).rows[0];
  return {
    controls: Object.fromEntries(
      Object.keys(defaults).map((key) => [
        key,
        settings[key as keyof IntegrationState],
      ]),
    ),
    stats,
    inbox: (
      await client.query(
        "SELECT event_id,received_via,received_at FROM integration_inbox WHERE scenario_id=$1 ORDER BY received_at DESC",
        [id],
      )
    ).rows,
    webhooks: (
      await client.query(
        "SELECT w.*,p.source_sequence FROM integration_webhooks w JOIN ui_publications p USING(event_id) WHERE p.scenario_id=$1 ORDER BY p.source_sequence DESC",
        [id],
      )
    ).rows.map(({ lease_token, ...row }) => row),
    activity: (
      await client.query(
        "SELECT * FROM integration_activity WHERE scenario_id=$1 ORDER BY id DESC LIMIT 20",
        [id],
      )
    ).rows,
  };
}
