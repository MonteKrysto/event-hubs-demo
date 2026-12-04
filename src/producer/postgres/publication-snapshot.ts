import type { AppStore } from "./store.js";
import type { PublicationSnapshot } from "../publication-ports.js";
import type { MessageView, StreamSnapshot } from "../../messaging/contracts.js";

export function publicationSnapshot(
  store: AppStore,
): Promise<PublicationSnapshot> {
  return store.transaction(async (client) => {
    await client.query(
      "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    );
    const counts = (
      await client.query<PublicationSnapshot["counts"]>(
        "SELECT COUNT(*)::int AS created,COUNT(*) FILTER(WHERE sent_at IS NULL)::int AS pending,COUNT(sent_at)::int AS sent FROM app_messages WHERE application_id=$1",
        [store.applicationId],
      )
    ).rows[0];
    const messages = (
      await client.query<MessageView>(
        "SELECT *,CASE WHEN sent_at IS NULL THEN 'local' ELSE 'sent' END AS stage FROM app_messages WHERE application_id=$1 ORDER BY sequence DESC LIMIT 100",
        [store.applicationId],
      )
    ).rows;
    const streams = (
      await client.query<PublicationSnapshot["streams"][number]>(
        "SELECT tenant_id,encounter_id,last_version FROM app_streams WHERE application_id=$1 ORDER BY tenant_id,encounter_id",
        [store.applicationId],
      )
    ).rows;
    const ordering = (
      await client.query<StreamSnapshot>(
        `SELECT s.*,json_build_array(s.application_id,s.tenant_id,s.encounter_id)::text AS ordering_key,
       (s.published_version::numeric+1)::text AS expected_version,
       (SELECT MIN(m.source_version)::text FROM app_messages m WHERE m.application_id=s.application_id AND m.tenant_id=s.tenant_id AND m.encounter_id=s.encounter_id AND m.sent_at IS NULL) AS next_queued_version
       FROM app_streams s WHERE s.application_id=$1 ORDER BY s.tenant_id,s.encounter_id`,
        [store.applicationId],
      )
    ).rows;
    const enabled = (
      await client.query<{ sender_enabled: boolean }>(
        "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
        [store.applicationId],
      )
    ).rows[0].sender_enabled;
    return {
      application_id: store.applicationId,
      enabled,
      counts,
      messages,
      streams,
      ordering,
    };
  });
}
