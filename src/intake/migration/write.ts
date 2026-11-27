import type { PoolClient } from "pg";
import type { LegacySnapshot } from "./models.js";
export async function copyLegacy(
  client: PoolClient,
  topic: string,
  data: LegacySnapshot,
): Promise<void> {
  await copySettings(client, topic, data);
  await copyMessages(client, data.messages);
  await copyReceipts(client, data.received);
  await copyStreams(client, data);
  await resetSequences(client);
}
async function copySettings(
  client: PoolClient,
  topic: string,
  data: LegacySnapshot,
): Promise<void> {
  for (const row of data.controls)
    await client.query(
      "UPDATE playground_controls SET producer_enabled=$2 WHERE topic=$1",
      [topic, row.producer_enabled],
    );
  for (const row of data.groups)
    await client.query(
      "INSERT INTO playground_groups(topic,group_id,label,enabled) VALUES($1,$2,$3,$4) ON CONFLICT(topic,group_id) DO UPDATE SET label=EXCLUDED.label,enabled=EXCLUDED.enabled",
      [topic, row.group_id, row.label, row.enabled],
    );
}
async function copyMessages(
  client: PoolClient,
  rows: LegacySnapshot["messages"],
): Promise<void> {
  for (const row of rows)
    await client.query(
      "INSERT INTO playground_messages(sequence,event_id,topic,body,created_at,sent_at,partition_id,kafka_offset,attempts,next_attempt_at,last_error,application_id,ordering_key,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
      [
        row.sequence,
        row.event_id,
        row.topic,
        row.body,
        row.created_at,
        row.sent_at,
        row.partition_id,
        row.kafka_offset,
        row.attempts,
        row.next_attempt_at,
        row.last_error,
        row.application_id || "demo-producer",
        row.ordering_key || null,
        row.tenant_id || null,
        row.encounter_id || null,
        row.source_version || null,
      ],
    );
}
async function copyReceipts(
  client: PoolClient,
  rows: LegacySnapshot["received"],
): Promise<void> {
  for (const row of rows)
    await client.query(
      "INSERT INTO playground_received(id,topic,group_id,event_id,payload,partition_id,kafka_offset,received_at,ordering_key,source_version,applied_at,applied_order) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,CASE WHEN $11::timestamptz IS NULL THEN NULL ELSE COALESCE($12::bigint,nextval('playground_apply_order')) END)",
      [
        row.id,
        row.topic,
        row.group_id,
        row.event_id,
        row.payload,
        row.partition_id,
        row.kafka_offset,
        row.received_at,
        row.ordering_key || null,
        row.source_version || null,
        row.ordering_key ? row.applied_at : row.received_at,
        row.applied_order || null,
      ],
    );
}
async function copyStreams(
  client: PoolClient,
  data: LegacySnapshot,
): Promise<void> {
  for (const row of data.streams)
    await client.query(
      "INSERT INTO playground_streams(topic,ordering_key,application_id,tenant_id,encounter_id,published_version) VALUES($1,$2,$3,$4,$5,$6)",
      [
        row.topic,
        row.ordering_key,
        row.application_id,
        row.tenant_id,
        row.encounter_id,
        row.published_version,
      ],
    );
  for (const row of data.consumerStreams)
    await client.query(
      "INSERT INTO playground_consumer_streams(topic,group_id,ordering_key,last_version) VALUES($1,$2,$3,$4)",
      [row.topic, row.group_id, row.ordering_key, row.last_version],
    );
}
async function resetSequences(client: PoolClient): Promise<void> {
  for (const [table, column] of [
    ["playground_messages", "sequence"],
    ["playground_received", "id"],
  ])
    await client.query(
      `SELECT setval(pg_get_serial_sequence($1,$2),GREATEST(COALESCE((SELECT MAX(${column}) FROM ${table}),0),1),EXISTS(SELECT 1 FROM ${table}))`,
      [table, column],
    );
  await client.query(
    "SELECT setval('playground_apply_order',GREATEST(COALESCE((SELECT MAX(applied_order) FROM playground_received),0),1),EXISTS(SELECT 1 FROM playground_received WHERE applied_order IS NOT NULL))",
  );
}
