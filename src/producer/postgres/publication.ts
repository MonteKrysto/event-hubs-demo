import type { BrokerAck } from "../../messaging/contracts.js";
import type { Publication } from "../publication-ports.js";
import type { AppStore } from "./store.js";
import { errorMessage } from "../../shared/errors.js";

export async function nextPublication(
  store: AppStore,
): Promise<Publication | null> {
  return (
    (
      await store.pool.query<Publication>(
        `SELECT m.*,o.ordering_key FROM app_messages m JOIN app_outbox o USING(request_id)
     LEFT JOIN app_streams s ON s.application_id=m.application_id AND s.tenant_id=m.tenant_id AND s.encounter_id=m.encounter_id
     WHERE m.application_id=$1 AND m.sent_at IS NULL AND m.next_attempt_at<=clock_timestamp()
       AND (o.ordering_key IS NULL OR m.source_version=s.published_version::numeric+1)
     ORDER BY m.sequence LIMIT 1`,
        [store.applicationId],
      )
    ).rows[0] || null
  );
}
export async function publicationAttempt(
  store: AppStore,
  id: string,
): Promise<void> {
  await store.pool.query(
    "UPDATE app_messages SET attempts=attempts+1 WHERE event_id=$1 AND application_id=$2",
    [id, store.applicationId],
  );
}
export async function published(
  store: AppStore,
  id: string,
  ack: BrokerAck,
): Promise<void> {
  await store.transaction(async (client) => {
    const row = (
      await client.query<Publication>(
        "SELECT * FROM app_messages WHERE event_id=$1 AND application_id=$2 FOR UPDATE",
        [id, store.applicationId],
      )
    ).rows[0];
    if (!row)
      throw new Error("Publication does not belong to this application.");
    if (row.sent_at) return;
    if (row.source_version) {
      const stream = (
        await client.query<{ published_version: string }>(
          "SELECT published_version FROM app_streams WHERE application_id=$1 AND tenant_id=$2 AND encounter_id=$3 FOR UPDATE",
          [row.application_id, row.tenant_id, row.encounter_id],
        )
      ).rows[0];
      if (
        !stream ||
        BigInt(row.source_version) !== BigInt(stream.published_version) + 1n
      )
        throw new Error(
          "Cannot acknowledge an encounter version before its predecessor.",
        );
      await client.query(
        "UPDATE app_streams SET published_version=$4 WHERE application_id=$1 AND tenant_id=$2 AND encounter_id=$3",
        [
          row.application_id,
          row.tenant_id,
          row.encounter_id,
          row.source_version,
        ],
      );
    }
    await client.query(
      "UPDATE app_messages SET sent_at=clock_timestamp(),partition_id=$3,kafka_offset=$4,last_error=NULL WHERE event_id=$1 AND application_id=$2",
      [id, store.applicationId, ack.partition, ack.baseOffset],
    );
    await client.query(
      `UPDATE app_outbox SET published_at=clock_timestamp() WHERE request_id=$1 AND NOT EXISTS
       (SELECT 1 FROM app_messages WHERE request_id=$1 AND sent_at IS NULL)`,
      [row.request_id],
    );
  });
}
export async function publicationFailed(
  store: AppStore,
  id: string,
  error: unknown,
): Promise<void> {
  await store.pool.query(
    `UPDATE app_messages SET last_error=$3,next_attempt_at=clock_timestamp()+LEAST(15,POWER(2,LEAST(attempts,4)))*interval '1 second'
     WHERE event_id=$1 AND application_id=$2`,
    [id, store.applicationId, errorMessage(error)],
  );
}
export async function resetPublicationRetries(store: AppStore): Promise<void> {
  await store.pool.query(
    "UPDATE app_messages SET next_attempt_at=clock_timestamp() WHERE application_id=$1 AND sent_at IS NULL",
    [store.applicationId],
  );
}
