import type { EachBatchPayload } from "kafkajs";
import type {
  ConsumerClient,
  ConsumerRepository,
  GroupState,
} from "./ports.js";
export async function applyBatch(
  store: ConsumerRepository,
  client: ConsumerClient,
  state: GroupState,
  stopping: () => boolean,
  { batch, isRunning, isStale, resolveOffset, heartbeat }: EachBatchPayload,
): Promise<void> {
  let savedOffset: string | undefined;
  for (const message of batch.messages) {
    if (!state.enabled || stopping() || !isRunning() || isStale()) break;
    await store.receive(state.group_id, {
      topic: batch.topic,
      partition: batch.partition,
      message,
    });
    resolveOffset(message.offset);
    savedOffset = message.offset;
    await heartbeat();
  }
  // Kafka progress follows durable inbox storage. A crash before commit safely repeats saved IDs.
  if (savedOffset !== undefined)
    await client.commitOffsets([
      {
        topic: batch.topic,
        partition: batch.partition,
        offset: (BigInt(savedOffset) + 1n).toString(),
      },
    ]);
}
