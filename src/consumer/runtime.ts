import type { ConsumerRepository, KafkaFactory } from "../delivery/ports.js";
import { ConsumerGroups } from "../delivery/consumers.js";
import type { ConsumerMonitor, ConsumerSnapshot } from "./ports.js";
import { AppError, errorMessage } from "../shared/errors.js";

export class ConsumerRuntime implements ConsumerMonitor {
  readonly consumers: ConsumerGroups;
  private stopping = false;
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private controls: Promise<void> = Promise.resolve();
  constructor(
    private readonly store: ConsumerRepository,
    private readonly readSnapshot: () => Promise<ConsumerSnapshot>,
    clients: KafkaFactory,
  ) {
    this.consumers = new ConsumerGroups(
      store,
      clients,
      () => this.stopping,
      3000,
    );
  }
  async start(): Promise<void> {
    await this.store.claimWorkers();
    await this.consumers.initialize();
    this.timer = setInterval(
      () =>
        this.tick().catch((error) =>
          console.error("Consumers:", errorMessage(error)),
        ),
      300,
    );
    this.timer.unref();
    this.tick().catch((error) =>
      console.error("Consumers:", errorMessage(error)),
    );
  }
  private tick(): Promise<void> {
    if (this.stopping) return Promise.resolve();
    this.running ??= this.consumers.reconcile().finally(() => {
      this.running = null;
    });
    return this.running;
  }
  setGroup(id: string, enabled: boolean): Promise<void> {
    const action = this.controls.then(async () => {
      const state = this.consumers.groups.get(id);
      if (!state) throw new AppError("Unknown consumer group.", 404);
      await this.store.setGroup(id, enabled);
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
    this.controls = action.catch(() => {});
    return action;
  }
  async snapshot(): Promise<ConsumerSnapshot> {
    const snapshot = await this.readSnapshot();
    return {
      ...snapshot,
      groups: snapshot.groups.map((group) => ({
        ...group,
        status: this.consumers.groups.get(group.group_id)?.status || "starting",
        error: this.consumers.groups.get(group.group_id)?.error || null,
      })),
    };
  }
  async stop(): Promise<void> {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controls;
    await this.running;
    await this.consumers.stop();
    this.store.releaseWorkers();
  }
}
