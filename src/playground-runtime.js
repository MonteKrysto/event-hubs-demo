import { kafka } from "./transport.js";

export class MessageRuntime {
  constructor(store, { clientFactory = kafka, retryMs = 3000 } = {}) {
    this.store = store;
    this.clientFactory = clientFactory;
    this.retryMs = retryMs;
    this.groups = new Map();
    this.producer = null;
    this.producerStatus = { status: "starting", error: null };
    this.stopping = false;
    this.controlWork = Promise.resolve();
  }

  async start() {
    await this.store.claimWorkers();
    for (const row of await this.store.groups())
      this.groups.set(row.group_id, {
        ...row,
        status: row.enabled ? "connecting" : "off",
        error: null,
        client: null,
        retryAt: 0,
      });
    this.timer = setInterval(
      () =>
        this.tick().catch((error) =>
          console.error("Messaging worker:", error.message),
        ),
      300,
    );
    this.timer.unref();
    // HTTP can accept into the outbox even when Event Hubs is unavailable at startup.
    this.tick().catch((error) =>
      console.error("Messaging worker startup:", error.message),
    );
  }

  tick() {
    if (this.stopping) return Promise.resolve();
    this.running ??= Promise.allSettled([this.pump(), this.reconcile()])
      .then((results) => {
        const failure = results.find((result) => result.status === "rejected");
        if (failure) throw failure.reason;
      })
      .finally(() => {
        this.running = null;
      });
    return this.running;
  }

  async pump() {
    const control = await this.store.controls();
    if (!control.producer_enabled) {
      this.producerStatus = { status: "off", error: null };
      return;
    }
    for (let n = 0; n < 12 && !this.stopping; n++) {
      if (!(await this.store.controls()).producer_enabled) return;
      const message = await this.store.next();
      if (!message) {
        if (this.producerStatus.status !== "error")
          this.producerStatus = { status: "ready", error: null };
        return;
      }
      await this.store.attempt(message.event_id);
      try {
        this.producerStatus = { status: "sending", error: null };
        if (!this.producer) {
          this.producer = this.clientFactory(
            "message-playground-producer",
            0,
          ).producer({ allowAutoTopicCreation: false, maxInFlightRequests: 1 });
          await this.producer.connect();
        }
        const acks = await this.producer.send({
          topic: this.store.topic,
          acks: -1,
          messages: [
            {
              key: this.store.key(message),
              value: JSON.stringify(this.store.payload(message)),
            },
          ],
        });
        if (!acks[0] || !/^\d+$/.test(acks[0].baseOffset))
          throw new Error("Event Hubs did not acknowledge the message.");
        // A crash after broker acceptance can resend the same ID. Each group deduplicates its own saved work.
        await this.store.sent(message.event_id, acks[0]);
        this.producerStatus = { status: "ready", error: null };
      } catch (error) {
        this.producerStatus = { status: "error", error: error.message };
        console.error(
          "Event Hubs send failed; message retained for retry:",
          error.message,
        );
        await this.store.failed(message.event_id, error);
        await this.disconnectProducer();
        // Retry backoff holds this encounter's later versions; another encounter may proceed.
        continue;
      }
    }
  }

  async disconnectProducer() {
    const producer = this.producer;
    this.producer = null;
    if (producer)
      await producer
        .disconnect()
        .catch((error) => console.error("Producer disconnect:", error.message));
  }

  async reconcile() {
    // Serializing a group's lifecycle prevents an off/on click from racing its connection attempt.
    for (const state of this.groups.values()) {
      if (this.stopping) return;
      if (state.needsDisconnect) await this.disconnectGroup(state);
      if (!state.enabled) {
        if (state.client) await this.disconnectGroup(state);
        state.status = "off";
      } else if (!state.client && Date.now() >= state.retryAt) {
        await this.connectGroup(state);
      }
    }
  }

  async connectGroup(state) {
    state.status = "connecting";
    state.error = null;
    const client = this.clientFactory(`message-${state.group_id}`, 0).consumer({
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
      if (state.client !== client || this.stopping || !state.enabled) return;
      state.status = "error";
      state.error = payload.error.message;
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
        eachBatch: async ({
          batch,
          isRunning,
          isStale,
          resolveOffset,
          heartbeat,
        }) => {
          let savedOffset;
          for (const message of batch.messages) {
            if (!state.enabled || this.stopping || !isRunning() || isStale())
              break;
            await this.store.receive(state.group_id, {
              topic: batch.topic,
              partition: batch.partition,
              message,
            });
            resolveOffset(message.offset);
            savedOffset = message.offset;
            await heartbeat();
          }
          // Every message through this offset is already durable. Commit once per batch:
          // a crash before this step redelivers saved messages, which the database deduplicates.
          if (savedOffset !== undefined)
            await client.commitOffsets([
              {
                topic: batch.topic,
                partition: batch.partition,
                offset: (BigInt(savedOffset) + 1n).toString(),
              },
            ]);
        },
      });
    } catch (error) {
      state.error = error.message;
      state.status = "error";
      console.error(
        `Consumer ${state.group_id} connection failed:`,
        error.message,
      );
      await this.disconnectGroup(state);
    }
  }

  async disconnectGroup(state) {
    const client = state.client;
    state.client = null;
    state.needsDisconnect = false;
    state.retryAt = Date.now() + this.retryMs;
    if (client) {
      await client
        .stop()
        .catch((error) => console.error("Consumer stop:", error.message));
      await client
        .disconnect()
        .catch((error) => console.error("Consumer disconnect:", error.message));
    }
  }

  serialize(work) {
    const next = this.controlWork.then(work);
    this.controlWork = next.catch(() => {});
    return next;
  }

  setProducer(enabled) {
    return this.serialize(async () => {
      await this.store.setProducer(enabled);
      if (!enabled) {
        await this.running;
        await this.disconnectProducer();
        this.producerStatus = { status: "off", error: null };
      } else {
        this.producerStatus = { status: "ready", error: null };
        await this.store.pool.query(
          "UPDATE playground_messages SET next_attempt_at=clock_timestamp() WHERE topic=$1 AND sent_at IS NULL",
          [this.store.topic],
        );
      }
    });
  }
  setGroup(id, enabled) {
    return this.serialize(async () => {
      await this.store.setGroup(id, enabled);
      const state = this.groups.get(id);
      if (!state)
        throw Object.assign(new Error("Unknown consumer group."), {
          status: 404,
        });
      state.enabled = enabled;
      await this.running;
      if (!enabled) {
        await this.disconnectGroup(state);
        state.status = "off";
        state.error = null;
      } else {
        state.retryAt = 0;
        state.status = "connecting";
      }
    });
  }

  async snapshot() {
    const state = await this.store.snapshot();
    return {
      ...state,
      producer: this.producerStatus,
      groups: state.groups.map((group) => {
        const live = this.groups.get(group.group_id);
        return {
          ...group,
          status: live?.status || "starting",
          error: live?.error || null,
        };
      }),
    };
  }

  async stop() {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controlWork;
    await this.running;
    await this.disconnectProducer();
    for (const state of this.groups.values()) await this.disconnectGroup(state);
    this.store.releaseWorkers();
  }
}
