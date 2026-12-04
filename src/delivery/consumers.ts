import type { ConsumerRepository, GroupState, KafkaFactory } from "./ports.js";
import { errorMessage } from "../shared/errors.js";
import { applyBatch } from "./batch.js";
export class ConsumerGroups {
  readonly groups = new Map<string, GroupState>();
  constructor(
    private readonly store: ConsumerRepository,
    private readonly clients: KafkaFactory,
    private readonly stopping: () => boolean,
    private readonly retryMs: number,
  ) {}
  async initialize(): Promise<void> {
    for (const row of await this.store.groups())
      this.groups.set(row.group_id, {
        ...row,
        status: row.enabled ? "connecting" : "off",
        error: null,
        client: null,
        retryAt: 0,
      });
  }
  async reconcile(): Promise<void> {
    for (const state of this.groups.values()) {
      if (this.stopping()) return;
      if (state.needsDisconnect) await this.disconnect(state);
      if (!state.enabled) {
        if (state.client) await this.disconnect(state);
        state.status = "off";
      } else if (!state.client && Date.now() >= state.retryAt)
        await this.connect(state);
    }
  }
  async connect(state: GroupState): Promise<void> {
    state.status = "connecting";
    state.error = null;
    const client = this.clients(`message-${state.group_id}`, 0).consumer({
      groupId: state.group_id,
      allowAutoTopicCreation: false,
      sessionTimeout: 30000,
      retry: { retries: 0, restartOnFailure: async () => false },
    });
    state.client = client;
    client.on(client.events.GROUP_JOIN, () => {
      if (state.client === client && state.enabled) state.status = "listening";
    });
    client.on(client.events.CRASH, ({ payload }) => {
      if (state.client !== client || this.stopping() || !state.enabled) return;
      state.status = "error";
      state.error = errorMessage(payload.error);
      state.needsDisconnect = true;
      console.error(
        `Consumer ${state.group_id} failed; progress preserved:`,
        state.error,
      );
    });
    try {
      await client.connect();
      await client.subscribe({
        topics: [this.store.topic],
        fromBeginning: true,
      });
      await client.run({
        autoCommit: false,
        partitionsConsumedConcurrently: 2,
        eachBatchAutoResolve: false,
        eachBatch: (batch) =>
          applyBatch(this.store, client, state, this.stopping, batch),
      });
    } catch (error) {
      state.error = errorMessage(error);
      state.status = "error";
      console.error(
        `Consumer ${state.group_id} connection failed:`,
        errorMessage(error),
      );
      await this.disconnect(state);
    }
  }
  async disconnect(state: GroupState): Promise<void> {
    const client = state.client;
    state.client = null;
    state.needsDisconnect = false;
    state.retryAt = Date.now() + this.retryMs;
    if (client) {
      await client
        .stop()
        .catch((error) => console.error("Consumer stop:", errorMessage(error)));
      await client
        .disconnect()
        .catch((error) =>
          console.error("Consumer disconnect:", errorMessage(error)),
        );
    }
  }
  async stop(): Promise<void> {
    for (const state of this.groups.values()) await this.disconnect(state);
  }
}
