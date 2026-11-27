import type { Queryable } from "../../infrastructure/postgres/database.js";
import type {
  ScenarioRow,
  AuthHistoryRow,
  PullRow,
  ReviewRow,
} from "../models.js";

import { interpret } from "../domain/index.js";

import { DemoError } from "./error.js";
import type { DemoService } from "./service.js";

export async function pull(service: DemoService, id: string): Promise<PullRow> {
  return service.history.transaction(async (client) => {
    const current = await service.getScenario(client, id);
    const rows = await service.historyRows(client, current);
    return (
      await client.query<PullRow>(
        "INSERT INTO ui_pulls (scenario_id,events) VALUES ($1,$2) RETURNING *",
        [id, JSON.stringify(rows)],
      )
    ).rows[0];
  }, "BEGIN ISOLATION LEVEL REPEATABLE READ");
}

export async function review(
  service: DemoService,
  id: string,
): Promise<ReviewRow> {
  return service.history.transaction(async (client) => {
    const current = await service.getScenario(client, id);
    if (current.claim.status && current.claim.status !== "denied")
      throw new DemoError(
        `This claim is ${current.claim.status}. There is no denial to evaluate.`,
        409,
      );
    const pull = (
      await client.query<PullRow>(
        "SELECT * FROM ui_pulls WHERE scenario_id=$1 ORDER BY id DESC LIMIT 1",
        [id],
      )
    ).rows[0];
    if (!pull)
      throw new DemoError(
        "Pull the latest authorization data before reviewing the denial.",
        409,
      );
    const decision = interpret(
      pull.events.map((row) => row.payload),
      [current.identity],
      [current.claim],
    ).decisions[0];
    return (
      await client.query<ReviewRow>(
        "INSERT INTO ui_reviews (scenario_id,pull_id,decision) VALUES ($1,$2,$3) RETURNING *",
        [id, pull.id, decision],
      )
    ).rows[0];
  }, "BEGIN ISOLATION LEVEL REPEATABLE READ");
}

export async function historyRows(
  client: Queryable,
  current: ScenarioRow,
): Promise<AuthHistoryRow[]> {
  const i = current.identity;
  return (
    await client.query<AuthHistoryRow>(
      "SELECT * FROM events WHERE tenant_id=$1 AND source_account_id=$2 AND source_encounter_id=$3 ORDER BY source_sequence",
      [i.tenant_id, i.source_account_id, i.source_encounter_id],
    )
  ).rows;
}
