import type { PoolClient } from "pg";
import { isDeepStrictEqual } from "node:util";
import type {
  IncomingRecord,
  MessagePayload,
} from "../../messaging/contracts.js";
import { decodeMessage } from "../../messaging/decode-message.js";
import type { ConsumerStore } from "./store.js";
export async function receive(
  store: ConsumerStore,
  groupId: string,
  record: IncomingRecord,
): Promise<void> {
  const decoded = decodeMessage(store.topic, record);
  await store.transaction(async (client) => {
    const last = decoded.key
      ? await lockStream(client, record.topic, groupId, decoded.key)
      : 0n;
    await saveIncoming(client, record, groupId, decoded);
    if (decoded.key)
      await applyContiguous(client, record.topic, groupId, decoded.key, last);
  });
}
async function lockStream(
  client: PoolClient,
  topic: string,
  groupId: string,
  key: string,
): Promise<bigint> {
  await client.query(
    "INSERT INTO consumer_streams(topic,group_id,ordering_key) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
    [topic, groupId, key],
  );
  return BigInt(
    (
      await client.query<{ last_version: string }>(
        "SELECT last_version FROM consumer_streams WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 FOR UPDATE",
        [topic, groupId, key],
      )
    ).rows[0].last_version,
  );
}
async function saveIncoming(
  client: PoolClient,
  record: IncomingRecord,
  groupId: string,
  { payload, key, version }: ReturnType<typeof decodeMessage>,
): Promise<void> {
  const result = await client.query(
    `INSERT INTO consumer_inbox(topic,group_id,event_id,payload,partition_id,kafka_offset,ordering_key,source_version,source_application_id,applied_at,applied_order)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,CASE WHEN $7::text IS NULL THEN clock_timestamp() ELSE NULL END,CASE WHEN $7::text IS NULL THEN nextval('consumer_apply_order') ELSE NULL END) ON CONFLICT DO NOTHING`,
    [
      record.topic,
      groupId,
      payload.id,
      payload,
      record.partition,
      record.message.offset,
      key,
      version,
      payload.application_id || null,
    ],
  );
  if (!result.rowCount) {
    const row = (
      await client.query<{ payload: MessagePayload }>(
        "SELECT payload FROM consumer_inbox WHERE topic=$1 AND group_id=$2 AND event_id=$3",
        [record.topic, groupId, payload.id],
      )
    ).rows[0];
    if (!row || !isDeepStrictEqual(row.payload, payload))
      throw new Error(
        "A message ID or encounter version was reused with different content.",
      );
  }
}
async function applyContiguous(
  client: PoolClient,
  topic: string,
  groupId: string,
  key: string,
  last: bigint,
): Promise<void> {
  // Persist inbox storage and contiguous business progress together, before advancing Kafka.
  while (last < 9223372036854775807n) {
    const applied = await client.query(
      "UPDATE consumer_inbox SET applied_at=clock_timestamp(),applied_order=nextval('consumer_apply_order') WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 AND source_version=$4 AND applied_at IS NULL RETURNING event_id",
      [topic, groupId, key, String(last + 1n)],
    );
    if (!applied.rowCount) break;
    last++;
  }
  await client.query(
    "UPDATE consumer_streams SET last_version=$4 WHERE topic=$1 AND group_id=$2 AND ordering_key=$3",
    [topic, groupId, key, String(last)],
  );
}
