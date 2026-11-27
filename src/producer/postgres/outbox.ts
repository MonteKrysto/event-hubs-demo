import type { OutboxBatch } from "../ports.js";
import { errorMessage } from "../../shared/errors.js";

import type { AppStore } from "./store.js";

export async function enabled(store: AppStore) {
  return (
    await store.pool.query(
      "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
      [store.applicationId],
    )
  ).rows[0].sender_enabled;
}

export async function setEnabled(store: AppStore, enabled: boolean) {
  if (typeof enabled !== "boolean")
    throw Object.assign(new Error("enabled must be true or false."), {
      status: 400,
    });
  await store.pool.query(
    "UPDATE app_settings SET sender_enabled=$2 WHERE application_id=$1",
    [store.applicationId, enabled],
  );
  if (enabled)
    await store.pool.query(
      "UPDATE app_outbox SET next_attempt_at=clock_timestamp() WHERE application_id=$1 AND handed_off_at IS NULL",
      [store.applicationId],
    );
}

export async function next(store: AppStore) {
  const { rows } = await store.pool.query<OutboxBatch>(
    `SELECT o.* FROM app_outbox o WHERE o.application_id=$1 AND o.handed_off_at IS NULL AND o.next_attempt_at <= clock_timestamp()
      AND NOT EXISTS(SELECT 1 FROM app_outbox earlier WHERE earlier.application_id=o.application_id AND earlier.handed_off_at IS NULL
        AND earlier.ordering_key IS NOT DISTINCT FROM o.ordering_key
        AND (CASE WHEN o.ordering_key IS NULL THEN (earlier.created_at,earlier.request_id)<(o.created_at,o.request_id) ELSE earlier.first_version<o.first_version END))
      ORDER BY o.created_at,o.request_id LIMIT 1`,
    [store.applicationId],
  );
  return rows[0] || null;
}

export async function attempt(store: AppStore, id: string) {
  await store.pool.query(
    "UPDATE app_outbox SET attempts=attempts+1 WHERE request_id=$1 AND application_id=$2",
    [id, store.applicationId],
  );
}

export async function handedOff(store: AppStore, id: string) {
  await store.pool.query(
    "UPDATE app_outbox SET handed_off_at=clock_timestamp(),last_error=NULL WHERE request_id=$1 AND application_id=$2",
    [id, store.applicationId],
  );
}

export async function failed(store: AppStore, id: string, error: unknown) {
  await store.pool.query(
    "UPDATE app_outbox SET last_error=$3,next_attempt_at=clock_timestamp()+LEAST(15,POWER(2,LEAST(attempts,4))) * interval '1 second' WHERE request_id=$1 AND application_id=$2",
    [id, store.applicationId, errorMessage(error)],
  );
}
