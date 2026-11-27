import type { Claim, Crosswalk } from "../models.js";
import { interpret } from "../domain/index.js";
import type { History } from "./history.js";
export function inspect(history: History) {
  return history.transaction(
    async (client) => ({
      events: await history.events(client),
      receipts: (await client.query("SELECT * FROM receipts ORDER BY id")).rows,
      rejections: (await client.query("SELECT * FROM rejections ORDER BY id"))
        .rows,
      flow_batches: (
        await client.query("SELECT * FROM flow_batches ORDER BY id")
      ).rows,
    }),
    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
  );
}
export function pull(
  history: History,
  crosswalk: Crosswalk[],
  claims: Claim[],
) {
  return history.transaction(async (client) => {
    const rows = await history.events(client);
    const report = {
      ...interpret(
        rows.map((row) => row.payload),
        crosswalk,
        claims,
      ),
      pulled_at: new Date().toISOString(),
      history_event_count: rows.length,
      through_ingest_id: rows.at(-1)?.ingest_id || "0",
    };
    const batch = await client.query<{ id: string }>(
      "INSERT INTO flow_batches(through_ingest_id,report) VALUES($1,$2) RETURNING id",
      [report.through_ingest_id, JSON.stringify(report)],
    );
    return { ...report, batch_id: batch.rows[0].id };
  }, "BEGIN ISOLATION LEVEL REPEATABLE READ");
}
