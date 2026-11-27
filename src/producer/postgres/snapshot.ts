import type { LocalSnapshot } from "../ports.js";
import type { MessageView, Encounter } from "../../messaging/contracts.js";

import type { AppStore } from "./store.js";

export async function snapshot(store: AppStore): Promise<LocalSnapshot> {
  return store.transaction(async (client) => {
    await client.query(
      "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    );
    const counts = (
      await client.query<LocalSnapshot["counts"]>(
        "SELECT COUNT(*)::int AS created,COUNT(*) FILTER(WHERE o.handed_off_at IS NULL)::int AS pending,COUNT(o.handed_off_at)::int AS handed_off FROM app_messages m JOIN app_outbox o USING(request_id) WHERE m.application_id=$1",
        [store.applicationId],
      )
    ).rows[0];
    const messages = (
      await client.query<MessageView>(
        "SELECT m.*,o.handed_off_at,o.attempts,o.last_error FROM app_messages m JOIN app_outbox o USING(request_id) WHERE m.application_id=$1 ORDER BY m.sequence DESC LIMIT 100",
        [store.applicationId],
      )
    ).rows;
    const enabled = (
      await client.query(
        "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
        [store.applicationId],
      )
    ).rows[0].sender_enabled;
    const streams = (
      await client.query<Encounter & { last_version: string }>(
        "SELECT tenant_id,encounter_id,last_version FROM app_streams WHERE application_id=$1 ORDER BY tenant_id,encounter_id",
        [store.applicationId],
      )
    ).rows;
    return {
      application_id: store.applicationId,
      enabled,
      counts,
      messages,
      streams,
    };
  });
}
