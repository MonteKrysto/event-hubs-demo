import type { PoolClient } from "pg";
import type {
  ConsumerStream,
  GroupSnapshot,
  IntakeSnapshot,
  MessageRow,
  ReceivedMessage,
  StreamSnapshot,
} from "../../messaging/contracts.js";
import type { MessageStore } from "./store.js";
export function snapshot(store: MessageStore): Promise<IntakeSnapshot> {
  return store.transaction(async (client) => {
    await client.query(
      "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    );
    const counts = (
      await client.query<IntakeSnapshot["counts"]>(
        "SELECT COUNT(*)::int AS created, COUNT(sent_at)::int AS sent, COUNT(*) FILTER(WHERE sent_at IS NULL)::int AS queued FROM playground_messages WHERE topic=$1",
        [store.topic],
      )
    ).rows[0];
    const messages = (
      await client.query<MessageRow>(
        "SELECT * FROM playground_messages WHERE topic=$1 ORDER BY sequence DESC LIMIT 100",
        [store.topic],
      )
    ).rows;
    const groups = await loadGroups(client, store.topic);
    const controls = (
      await client.query<{ producer_enabled: boolean }>(
        "SELECT * FROM playground_controls WHERE topic=$1",
        [store.topic],
      )
    ).rows[0];
    const ordering = (
      await client.query<StreamSnapshot>(
        `SELECT s.*, (s.published_version::numeric+1)::text AS expected_version,
    (SELECT MIN(m.source_version)::text FROM playground_messages m WHERE m.topic=s.topic AND m.ordering_key=s.ordering_key AND m.sent_at IS NULL) AS next_queued_version
    FROM playground_streams s WHERE s.topic=$1 ORDER BY s.ordering_key LIMIT 100`,
        [store.topic],
      )
    ).rows;
    return {
      ordering,
      topic: store.topic,
      producer_enabled: controls.producer_enabled,
      counts,
      messages,
      groups,
    };
  });
}
async function loadGroups(
  client: PoolClient,
  topic: string,
): Promise<GroupSnapshot[]> {
  const rows = (
    await client.query<Omit<GroupSnapshot, "messages" | "streams">>(
      `SELECT g.*,
   (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NOT NULL) AS received,
   (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NULL) AS buffered,
   (SELECT COUNT(*)::int FROM playground_messages m WHERE m.topic=g.topic AND m.sent_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM playground_received r WHERE r.topic=m.topic AND r.group_id=g.group_id AND r.event_id=m.event_id AND r.applied_at IS NOT NULL)) AS waiting
   FROM playground_groups g WHERE g.topic=$1 ORDER BY g.group_id`,
      [topic],
    )
  ).rows;
  const groups: GroupSnapshot[] = [];
  for (const row of rows) {
    const messages = (
      await client.query<ReceivedMessage>(
        "SELECT * FROM playground_received WHERE topic=$1 AND group_id=$2 AND applied_at IS NOT NULL ORDER BY applied_order DESC LIMIT 100",
        [topic, row.group_id],
      )
    ).rows;
    const streams = (
      await client.query<ConsumerStream>(
        `SELECT c.ordering_key,c.last_version,c.ordering_key::jsonb->>0 AS application_id,c.ordering_key::jsonb->>1 AS tenant_id,c.ordering_key::jsonb->>2 AS encounter_id,
    (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=c.topic AND r.group_id=c.group_id AND r.ordering_key=c.ordering_key AND r.applied_at IS NULL) AS buffered
    FROM playground_consumer_streams c WHERE c.topic=$1 AND c.group_id=$2 ORDER BY c.ordering_key LIMIT 100`,
        [topic, row.group_id],
      )
    ).rows;
    groups.push({ ...row, messages, streams });
  }
  return groups;
}
