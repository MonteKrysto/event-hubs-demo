import { parseArgs } from "node:util";
import { ROOT } from "../../shared/assets.js";
export const help = `Synthetic Humata → Event Hubs (Kafka) → PostgreSQL history → Flow

Usage: npm start -- <command> [options]

  ready       Wait for authenticated Kafka topic metadata
  sink        Continuously receive Kafka events into PostgreSQL
  sample      Print a fresh synthetic four-event JSON array [--output FILE]
  produce     Publish saved scenario or JSON array [--file FILE] [--duplicate]
  inspect     Show events, receipts, rejected records, and Flow batches
  flow-pull   Run the daily-style Flow query [--crosswalk FILE] [--claims FILE]
  demo        Publish, await this run's receipts, pull, and verify [--timeout SECONDS]

PostgreSQL: DATABASE_URL; optional DB_SCHEMA (default public).
All data is synthetic. Flow recommendations require human review.`;

export function parseCli(args: string[]) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      help: { type: "boolean", short: "h" },
      output: { type: "string" },
      file: { type: "string" },
      duplicate: { type: "boolean" },
      timeout: { type: "string", default: "90" },
      crosswalk: { type: "string", default: `${ROOT}fixtures/crosswalk.json` },
      claims: { type: "string", default: `${ROOT}fixtures/claims.json` },
    },
  });
  return { values, positionals };
}
export type CliOptions = ReturnType<typeof parseCli>["values"];
