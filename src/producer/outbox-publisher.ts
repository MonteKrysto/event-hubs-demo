import type { KafkaFactory, ProducerClient } from "../delivery/ports.js";
import type { WorkerStatus } from "../messaging/contracts.js";
import type { PublicationRepository } from "./publication-ports.js";
import { publicationKey, publicationPayload } from "./publication-message.js";
import { errorMessage } from "../shared/errors.js";

export class OutboxPublisher {
  status: WorkerStatus = { status: "starting", error: null };
  private client: ProducerClient | null = null;
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private controls: Promise<void> = Promise.resolve();
  private stopping = false;
  constructor(
    private readonly store: PublicationRepository,
    private readonly clients: KafkaFactory,
  ) {}
  async start(): Promise<void> {
    await this.store.claimSender();
    this.timer = setInterval(
      () =>
        this.pump().catch((error) =>
          console.error("Outbox publisher:", errorMessage(error)),
        ),
      300,
    );
    this.timer.unref();
    this.pump().catch((error) =>
      console.error("Outbox publisher:", errorMessage(error)),
    );
  }
  pump(): Promise<void> {
    if (this.stopping) return Promise.resolve();
    this.running ??= this.deliver().finally(() => {
      this.running = null;
    });
    return this.running;
  }
  private async deliver(): Promise<void> {
    if (!(await this.store.enabled())) {
      this.status = { status: "off", error: null };
      return;
    }
    for (let n = 0; n < 100 && !this.stopping; n++) {
      if (!(await this.store.enabled())) return;
      const message = await this.store.nextPublication();
      if (!message) {
        if (this.status.status !== "error")
          this.status = { status: "ready", error: null };
        return;
      }
      await this.store.publicationAttempt(message.event_id);
      try {
        this.status = { status: "sending", error: null };
        if (!this.client) {
          this.client = this.clients("application-outbox-producer", 0).producer(
            {
              allowAutoTopicCreation: false,
              maxInFlightRequests: 1,
            },
          );
          await this.client.connect();
        }
        const acks = await this.client.send({
          topic: this.store.topic,
          acks: -1,
          messages: [
            {
              key: publicationKey(message),
              value: JSON.stringify(publicationPayload(message)),
            },
          ],
        });
        const ack = acks[0];
        if (
          acks.length !== 1 ||
          !ack ||
          ack.topicName !== this.store.topic ||
          !Number.isInteger(ack.partition) ||
          ack.partition < 0 ||
          typeof ack.baseOffset !== "string" ||
          !/^\d+$/.test(ack.baseOffset)
        )
          throw new Error("Event Hubs did not acknowledge this message.");
        await this.store.published(message.event_id, {
          partition: ack.partition,
          baseOffset: ack.baseOffset,
        });
        this.status = { status: "ready", error: null };
      } catch (error) {
        this.status = { status: "error", error: errorMessage(error) };
        console.error(
          "Kafka publication failed; local outbox retained:",
          errorMessage(error),
        );
        await this.store.publicationFailed(message.event_id, error);
        await this.disconnect();
      }
    }
  }
  setEnabled(enabled: boolean): Promise<void> {
    const action = this.controls.then(async () => {
      await this.store.setEnabled(enabled);
      await this.running;
      if (!enabled) await this.disconnect();
      else await this.store.resetPublicationRetries();
      this.status = { status: enabled ? "ready" : "off", error: null };
    });
    this.controls = action.catch(() => {});
    return action;
  }
  private async disconnect(): Promise<void> {
    const client = this.client;
    this.client = null;
    if (client)
      await client
        .disconnect()
        .catch((error) =>
          console.error("Producer disconnect:", errorMessage(error)),
        );
  }
  async stop(): Promise<void> {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controls;
    await this.running;
    await this.disconnect();
    this.store.releaseSender();
  }
}
