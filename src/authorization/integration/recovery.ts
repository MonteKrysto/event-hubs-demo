import type { SourcePage, RecoveryResult } from "./models.js";

import { cursor, simulated } from "./validation.js";
import {
  claimRecovery,
  finishRecovery,
  failRecovery,
} from "./recovery-lease.js";
import { fetchPage, commitPage } from "./recovery-page.js";
import { randomUUID } from "node:crypto";

import { DemoError } from "../demo/error.js";
import type { IntegrationDemo } from "./service.js";

export async function sourcePage(
  integration: IntegrationDemo,
  id: string,
  after: string = "0",
  through?: string,
): Promise<SourcePage> {
  after = cursor(after);
  if (through !== undefined) through = cursor(through);
  return integration.history.transaction(async (client) => {
    await integration.service.getScenario(client, id);
    if (!(await integration.state(client, id)).api_available)
      throw simulated("The simulated Humata API is unavailable.");
    const maximum = (
      await client.query<{ cursor: string }>(
        "SELECT COALESCE(MAX(source_sequence),0)::text AS cursor FROM ui_publications WHERE scenario_id=$1",
        [id],
      )
    ).rows[0].cursor;
    const upper = through ?? maximum;
    if (BigInt(after) > BigInt(upper) || BigInt(upper) > BigInt(maximum))
      throw new DemoError(
        "The requested history position is outside this encounter’s history.",
      );
    const rows = (
      await client.query(
        `SELECT event,source_sequence FROM ui_publications
        WHERE scenario_id=$1 AND source_sequence>$2 AND source_sequence<=$3 ORDER BY source_sequence LIMIT $4`,
        [id, after, upper, integration.pageSize],
      )
    ).rows;
    const next = rows.at(-1)?.source_sequence || after;
    return {
      events: rows.map((row) => row.event),
      next_cursor: String(next),
      through: upper,
      has_more: BigInt(next) < BigInt(upper),
    };
  }, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
}

export async function recover(
  integration: IntegrationDemo,
  id: string,
): Promise<RecoveryResult> {
  const current = await integration.service.getScenario(
      integration.history.pool,
      id,
    ),
    token = randomUUID();
  let position = await claimRecovery(integration, id, token),
    through: string | undefined;
  let recovered = 0,
    duplicates = 0,
    pages = 0;
  try {
    do {
      const page = await fetchPage(integration, current, position, through);
      const committed = await commitPage(
        integration,
        id,
        token,
        position,
        page,
      );
      recovered += committed.recovered;
      duplicates += committed.duplicates;
      pages++;
      position = page.next_cursor;
      through = page.through;
      if (!page.has_more) break;
    } while (pages < 100);
    const result = {
      recovered,
      duplicates,
      pages,
      cursor: position,
      caught_up: position === through,
    };
    await finishRecovery(integration, id, token, result, through);
    return result;
  } catch (error) {
    return failRecovery(integration, id, token, error);
  }
}
