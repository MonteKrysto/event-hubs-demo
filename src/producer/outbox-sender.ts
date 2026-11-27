import type { OutboxRepository, IntakePort } from "./ports.js";
import type { WorkerStatus } from "../messaging/contracts.js";
import { errorMessage } from "../shared/errors.js";
export class AppSender {
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private controls: Promise<void>;
  private stopping: boolean;
  status: WorkerStatus;
  constructor(
    readonly store: OutboxRepository,
    public intake: IntakePort,
  ) {
    this.store = store;
    this.intake = intake;
    this.status = { status: "starting", error: null };
    this.stopping = false;
    this.controls = Promise.resolve();
  }
  async start() {
    await this.store.claimSender();
    this.timer = setInterval(
      () =>
        this.pump().catch((error) =>
          console.error("Application sender:", errorMessage(error)),
        ),
      300,
    );
    this.timer.unref();
    this.pump().catch((error) =>
      console.error("Application sender:", errorMessage(error)),
    );
  }
  pump() {
    if (this.stopping) return Promise.resolve();
    this.running ??= this.deliver().finally(() => {
      this.running = null;
    });
    return this.running;
  }
  async deliver() {
    if (!(await this.store.enabled())) {
      this.status = { status: "off", error: null };
      return;
    }
    for (let n = 0; n < 5 && !this.stopping; n++) {
      if (!(await this.store.enabled())) return;
      const row = await this.store.next();
      if (!row) {
        if (this.status.status !== "error")
          this.status = { status: "ready", error: null };
        return;
      }
      await this.store.attempt(row.request_id);
      try {
        this.status = { status: "sending", error: null };
        const ack = await (row.ordering_key
          ? this.intake.submit(row.payload)
          : this.intake.submitLegacy(row.payload));
        if (
          ack.status !== "accepted" ||
          ack.request_id !== row.request_id ||
          ack.accepted !== row.message_count
        )
          throw new Error("Central intake did not confirm the saved batch.");
        await this.store.handedOff(row.request_id);
        this.status = { status: "ready", error: null };
      } catch (error) {
        this.status = { status: "error", error: errorMessage(error) };
        console.error(
          "Application handoff failed; local outbox retained:",
          errorMessage(error),
        );
        await this.store.failed(row.request_id, error);
        // Backoff blocks later batches of this encounter, while other encounters remain eligible.
        continue;
      }
    }
  }
  setEnabled(enabled: boolean) {
    const action = this.controls.then(async () => {
      await this.store.setEnabled(enabled);
      await this.running;
      this.status = { status: enabled ? "ready" : "off", error: null };
    });
    this.controls = action.catch(() => {});
    return action;
  }
  async stop() {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controls;
    await this.running;
    this.store.releaseSender();
  }
}
