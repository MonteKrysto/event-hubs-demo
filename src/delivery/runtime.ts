import type { RuntimeSnapshot } from "../messaging/contracts.js";
import { AppError, errorMessage } from "../shared/errors.js";
import { ConsumerGroups } from "./consumers.js";
import { MessagePublisher } from "./publisher.js";
import type { DeliveryRepository, GroupState, KafkaFactory } from "./ports.js";
export class MessageRuntime {
  readonly publisher: MessagePublisher;
  readonly consumers: ConsumerGroups;
  private stopping = false;
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private controlWork: Promise<void> = Promise.resolve();
  constructor(
    readonly store: DeliveryRepository,
    {
      clientFactory,
      retryMs = 3000,
    }: { clientFactory: KafkaFactory; retryMs?: number },
  ) {
    this.publisher = new MessagePublisher(store, clientFactory);
    this.consumers = new ConsumerGroups(
      store,
      clientFactory,
      () => this.stopping,
      retryMs,
    );
  }
  get groups() {
    return this.consumers.groups;
  }
  async start(): Promise<void> {
    await this.store.claimWorkers();
    await this.consumers.initialize();
    this.timer = setInterval(
      () =>
        this.tick().catch((error) =>
          console.error("Messaging worker:", errorMessage(error)),
        ),
      300,
    );
    this.timer.unref();
    this.tick().catch((error) =>
      console.error("Messaging worker startup:", errorMessage(error)),
    );
  }
  tick(): Promise<void> {
    if (this.stopping) return Promise.resolve();
    this.running ??= Promise.allSettled([
      this.pump(),
      this.consumers.reconcile(),
    ])
      .then((results) => {
        const failure = results.find((result) => result.status === "rejected");
        if (failure?.status === "rejected") throw failure.reason;
      })
      .finally(() => {
        this.running = null;
      });
    return this.running;
  }
  pump(): Promise<void> {
    return this.publisher.pump(() => this.stopping);
  }
  connectGroup(state: GroupState): Promise<void> {
    return this.consumers.connect(state);
  }
  private serialize(work: () => Promise<void>): Promise<void> {
    const next = this.controlWork.then(work);
    this.controlWork = next.catch(() => {});
    return next;
  }
  setProducer(enabled: boolean): Promise<void> {
    return this.serialize(async () => {
      await this.store.setProducer(enabled);
      if (!enabled) {
        await this.running;
        await this.publisher.disconnect();
        this.publisher.status = { status: "off", error: null };
      } else {
        this.publisher.status = { status: "ready", error: null };
        await this.store.resetRetries();
      }
    });
  }
  setGroup(id: string, enabled: boolean): Promise<void> {
    return this.serialize(async () => {
      await this.store.setGroup(id, enabled);
      const state = this.groups.get(id);
      if (!state) throw new AppError("Unknown consumer group.", 404);
      state.enabled = enabled;
      await this.running;
      if (!enabled) {
        await this.consumers.disconnect(state);
        state.status = "off";
        state.error = null;
      } else {
        state.retryAt = 0;
        state.status = "connecting";
      }
    });
  }
  async snapshot(): Promise<RuntimeSnapshot> {
    const state = await this.store.snapshot();
    return {
      ...state,
      producer: this.publisher.status,
      groups: state.groups.map((group) => ({
        ...group,
        status: this.groups.get(group.group_id)?.status || "starting",
        error: this.groups.get(group.group_id)?.error || null,
      })),
    };
  }
  async stop(): Promise<void> {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controlWork;
    await this.running;
    await this.publisher.disconnect();
    await this.consumers.stop();
    this.store.releaseWorkers();
  }
}
