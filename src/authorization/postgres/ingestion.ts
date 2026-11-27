import { isDeepStrictEqual } from "node:util";
import type { PoolClient } from "pg";
import { eventKey, InvalidEvent, validate } from "../domain/index.js";
import { errorMessage, errorProperty } from "../../shared/errors.js";
import type { AuthEvent, Location } from "../models.js";
import type { History } from "./history.js";
const decoder = new TextDecoder("utf-8", { fatal: true });
type Parsed =
  | { event: AuthEvent; reason?: never }
  | { event?: never; reason: string };
function parse(raw: Buffer | null, key: Buffer | null): Parsed {
  try {
    if (raw === null)
      throw new InvalidEvent(
        "Tombstone records are not prior-authorization events",
      );
    const event: unknown = JSON.parse(decoder.decode(raw));
    validate(event);
    if (key === null || decoder.decode(key) !== eventKey(event))
      throw new InvalidEvent(
        "Kafka key must match tenant and source encounter",
      );
    return { event };
  } catch (error) {
    if (
      !(
        error instanceof InvalidEvent ||
        error instanceof SyntaxError ||
        errorProperty(error, "code") === "ERR_ENCODING_INVALID_ENCODED_DATA"
      )
    )
      throw error;
    return { reason: errorMessage(error) };
  }
}
export async function ingest(
  history: History,
  raw: Buffer | null,
  key: Buffer | null,
  location: Location,
): Promise<"stored" | "duplicate" | "rejected"> {
  const parsed = parse(raw, key);
  return history.transaction(async (client) => {
    let reason = parsed.reason;
    const stored = parsed.event
      ? await saveEvent(client, parsed.event, location)
      : "rejected";
    if (stored !== "stored" && stored !== "duplicate" && stored !== "rejected")
      reason = stored;
    const result = reason
      ? "rejected"
      : (stored as "stored" | "duplicate" | "rejected");
    if (reason)
      await client.query(
        "INSERT INTO rejections(topic,partition_id,kafka_offset,reason,raw_base64) VALUES($1,$2,$3,$4,$5)",
        [
          location.topic,
          location.partition,
          location.offset,
          reason,
          (raw || Buffer.alloc(0)).toString("base64"),
        ],
      );
    await history.receipt(
      client,
      location,
      result === "rejected" ? null : parsed.event!.event_id,
      result,
    );
    return result;
  });
}
async function saveEvent(
  client: PoolClient,
  event: AuthEvent,
  location: Location,
): Promise<string> {
  const inserted = await client.query(
    "INSERT INTO events(event_id,tenant_id,source_account_id,source_encounter_id,source_sequence,topic,partition_id,kafka_offset,payload) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING RETURNING event_id",
    [
      event.event_id,
      event.tenant_id,
      event.source_account_id,
      event.source_encounter_id,
      event.source_sequence,
      location.topic,
      location.partition,
      location.offset,
      JSON.stringify(event),
    ],
  );
  if (inserted.rowCount) return "stored";
  const existing = await client.query<{ payload: AuthEvent }>(
    "SELECT payload FROM events WHERE event_id=$1",
    [event.event_id],
  );
  if (existing.rowCount && isDeepStrictEqual(existing.rows[0].payload, event))
    return "duplicate";
  return existing.rowCount
    ? "Conflicting payload for an existing event_id"
    : "Conflicting event for an existing source sequence";
}
