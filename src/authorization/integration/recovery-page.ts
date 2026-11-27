import type { ScenarioRow } from "../models.js";
import type { SourcePage } from "./models.js";
import type { IntegrationDemo } from "./service.js";
import { DemoError } from "../demo/error.js";
import { cursor } from "./validation.js";
export async function fetchPage(
  integration: IntegrationDemo,
  current: ScenarioRow,
  position: string,
  through?: string,
): Promise<SourcePage> {
  const url = new URL(
    `${integration.baseUrl}/api/humata/scenarios/${current.id}/changes`,
  );
  url.searchParams.set("after", position);
  if (through !== undefined) url.searchParams.set("through", through);
  const response = await integration.fetch(url, {
    headers: { "x-demo-api-key": integration.apiKey },
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok)
    throw new Error(
      `Humata API returned HTTP ${response.status}. The saved bookmark has been kept.`,
    );
  const page = (await response.json()) as SourcePage;
  return validatePage(page, current, position, through, integration.pageSize);
}
function validatePage(
  page: SourcePage,
  current: ScenarioRow,
  position: string,
  through: string | undefined,
  pageSize: number,
): SourcePage {
  const next = cursor(page.next_cursor),
    bound = cursor(page.through);
  if (
    !Array.isArray(page.events) ||
    page.events.length > pageSize ||
    typeof page.has_more !== "boolean" ||
    (through !== undefined && bound !== through) ||
    BigInt(next) < BigInt(position) ||
    BigInt(next) > BigInt(bound) ||
    page.has_more !== BigInt(next) < BigInt(bound) ||
    (!page.events.length && next !== position)
  )
    throw new Error(
      "Humata API returned an invalid page. The saved bookmark has been kept.",
    );
  let previous = BigInt(position);
  for (const event of page.events) {
    if (
      BigInt(event.source_sequence) <= previous ||
      BigInt(event.source_sequence) > BigInt(next) ||
      event.tenant_id !== current.identity.tenant_id ||
      event.source_account_id !== current.identity.source_account_id ||
      event.source_encounter_id !== current.identity.source_encounter_id
    )
      throw new Error(
        "Humata API returned an inconsistent page. The saved bookmark has been kept.",
      );
    previous = BigInt(event.source_sequence);
  }
  if (previous !== BigInt(next) || (page.has_more && next === position))
    throw new Error("Humata API did not advance safely.");
  return { ...page, next_cursor: next, through: bound };
}
export function commitPage(
  integration: IntegrationDemo,
  id: string,
  token: string,
  position: string,
  page: SourcePage,
): Promise<{ recovered: number; duplicates: number }> {
  return integration.history.transaction(async (client) => {
    const state = await integration.state(client, id, true);
    if (state.recovery_token !== token || state.recovery_cursor !== position)
      throw new DemoError(
        "Another API check owns this bookmark. Retry this check.",
        409,
      );
    let recovered = 0,
      duplicates = 0;
    for (const event of page.events) {
      const result = await integration.accept(client, event, "api");
      if (result.result === "accepted") recovered++;
      else duplicates++;
    }
    // Inbox, outbox, and bookmark commit together; broker publication happens later.
    await client.query(
      "UPDATE integration_state SET recovery_cursor=$2,recovery_error=NULL,recovery_until=clock_timestamp()+interval '30 seconds' WHERE scenario_id=$1",
      [id, page.next_cursor],
    );
    return { recovered, duplicates };
  });
}
