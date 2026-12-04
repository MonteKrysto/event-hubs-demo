import type { ConsumerStore } from "./store.js";
import type {
  GroupSnapshot,
  ReceivedMessage,
  ConsumerStream,
} from "../../messaging/contracts.js";
import type { ConsumerSnapshot } from "../ports.js";

export function consumerSnapshot(
  store: ConsumerStore,
): Promise<ConsumerSnapshot> {
  return store.transaction(async (client) => {
    await client.query(
      "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    );
    const groups = (
      await client.query<Omit<GroupSnapshot, "messages" | "streams">>(
        `SELECT g.*,
       (SELECT COUNT(*)::int FROM consumer_inbox r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NOT NULL) AS received,
       (SELECT COUNT(*)::int FROM consumer_inbox r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NULL) AS buffered,
       0 AS waiting FROM consumer_groups g WHERE g.topic=$1 ORDER BY g.group_id`,
        [store.topic],
      )
    ).rows;
    const results: ConsumerSnapshot["groups"] = [];
    for (const group of groups) {
      const messages = (
        await client.query<ReceivedMessage>(
          `SELECT r.* FROM consumer_inbox r
         WHERE r.topic=$1 AND r.group_id=$2 AND r.applied_at IS NOT NULL ORDER BY r.applied_order DESC LIMIT 100`,
          [store.topic, group.group_id],
        )
      ).rows;
      const streams = (
        await client.query<ConsumerStream>(
          `SELECT c.ordering_key,c.last_version,c.ordering_key::jsonb->>0 AS application_id,c.ordering_key::jsonb->>1 AS tenant_id,c.ordering_key::jsonb->>2 AS encounter_id,
         (SELECT COUNT(*)::int FROM consumer_inbox r WHERE r.topic=c.topic AND r.group_id=c.group_id AND r.ordering_key=c.ordering_key AND r.applied_at IS NULL) AS buffered
         FROM consumer_streams c WHERE c.topic=$1 AND c.group_id=$2 ORDER BY c.ordering_key LIMIT 100`,
          [store.topic, group.group_id],
        )
      ).rows;
      const counts = (
        await client.query<{ application_id: string; received: number }>(
          `SELECT r.source_application_id AS application_id,COUNT(*)::int AS received FROM consumer_inbox r
         WHERE r.topic=$1 AND r.group_id=$2 AND r.applied_at IS NOT NULL
         GROUP BY r.source_application_id`,
          [store.topic, group.group_id],
        )
      ).rows;
      results.push({
        ...group,
        messages,
        streams,
        application_counts: Object.fromEntries(
          counts
            .filter((row) => row.application_id)
            .map((row) => [row.application_id, row.received]),
        ),
      });
    }
    return { topic: store.topic, groups: results };
  });
}
