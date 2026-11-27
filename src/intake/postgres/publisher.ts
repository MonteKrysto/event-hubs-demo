import type { MessageRow, BrokerAck } from "../../messaging/contracts.js";
import { errorMessage } from "../../shared/errors.js";

import type { MessageStore } from "./store.js";

export async function next(store: MessageStore) {
  // Only the next source version can publish. A missing/retrying version blocks its own stream.
  return (
    (
      await store.pool.query<MessageRow>(
        `SELECT m.* FROM playground_messages m
      LEFT JOIN playground_streams s ON s.topic=m.topic AND s.ordering_key=m.ordering_key
      WHERE m.topic=$1 AND m.sent_at IS NULL AND m.next_attempt_at <= clock_timestamp()
      AND (m.ordering_key IS NULL OR m.source_version=s.published_version::numeric+1)
      ORDER BY m.sequence LIMIT 1`,
        [store.topic],
      )
    ).rows[0] || null
  );
}

export async function attempt(store: MessageStore, id: string) {
  await store.pool.query(
    "UPDATE playground_messages SET attempts=attempts+1 WHERE event_id=$1 AND topic=$2",
    [id, store.topic],
  );
}

export async function sent(store: MessageStore, id: string, ack: BrokerAck) {
  await store.transaction(async (client) => {
    const row = (
      await client.query<MessageRow>(
        "SELECT * FROM playground_messages WHERE event_id=$1 AND topic=$2 FOR UPDATE",
        [id, store.topic],
      )
    ).rows[0];
    if (!row || row.sent_at) return;
    if (row.ordering_key) {
      const stream = (
        await client.query(
          "SELECT published_version FROM playground_streams WHERE topic=$1 AND ordering_key=$2 FOR UPDATE",
          [store.topic, row.ordering_key],
        )
      ).rows[0];
      if (BigInt(row.source_version!) !== BigInt(stream.published_version) + 1n)
        throw new Error(
          "Cannot acknowledge a later encounter version before its predecessor.",
        );
      await client.query(
        "UPDATE playground_streams SET published_version=$3 WHERE topic=$1 AND ordering_key=$2",
        [store.topic, row.ordering_key, row.source_version],
      );
    }
    await client.query(
      "UPDATE playground_messages SET sent_at=clock_timestamp(),partition_id=$3,kafka_offset=$4,last_error=NULL WHERE event_id=$1 AND topic=$2",
      [id, store.topic, ack.partition, ack.baseOffset],
    );
  });
}

export async function failed(store: MessageStore, id: string, error: unknown) {
  await store.pool.query(
    `UPDATE playground_messages SET last_error=$3, next_attempt_at=clock_timestamp()+LEAST(15,POWER(2,LEAST(attempts,4))) * interval '1 second' WHERE event_id=$1 AND topic=$2`,
    [id, store.topic, errorMessage(error)],
  );
}
