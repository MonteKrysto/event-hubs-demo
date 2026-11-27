import type {
  DeliveryRepository,
  KafkaFactory,
  ProducerClient,
} from "./ports.js";
import type { WorkerStatus } from "../messaging/contracts.js";
import { errorMessage } from "../shared/errors.js";
export class MessagePublisher {
  private client: ProducerClient | null = null;
  status: WorkerStatus = { status: "starting", error: null };
  constructor(
    private readonly store: DeliveryRepository,
    private readonly clients: KafkaFactory,
  ) {}
  async pump(stopping: () => boolean): Promise<void> {
    if (!(await this.store.controls()).producer_enabled) {
      this.status = { status: "off", error: null };
      return;
    }
    for (let n = 0; n < 12 && !stopping(); n++) {
      if (!(await this.store.controls()).producer_enabled) return;
      const message = await this.store.next();
      if (!message) {
        if (this.status.status !== "error")
          this.status = { status: "ready", error: null };
        return;
      }
      await this.store.attempt(message.event_id);
      try {
        this.status = { status: "sending", error: null };
        if (!this.client) {
          this.client = this.clients("message-playground-producer", 0).producer(
            { allowAutoTopicCreation: false, maxInFlightRequests: 1 },
          );
          await this.client.connect();
        }
        const acks = await this.client.send({
          topic: this.store.topic,
          acks: -1,
          messages: [
            {
              key: this.store.key(message),
              value: JSON.stringify(this.store.payload(message)),
            },
          ],
        });
        if (
          !acks[0] ||
          typeof acks[0].baseOffset !== "string" ||
          !/^\d+$/.test(acks[0].baseOffset)
        )
          throw new Error("Event Hubs did not acknowledge the message.");
        await this.store.sent(message.event_id, {
          partition: acks[0].partition,
          baseOffset: acks[0].baseOffset,
        });
        this.status = { status: "ready", error: null };
      } catch (error) {
        this.status = { status: "error", error: errorMessage(error) };
        console.error(
          "Event Hubs send failed; message retained for retry:",
          errorMessage(error),
        );
        await this.store.failed(message.event_id, error);
        await this.disconnect();
      }
    }
  }
  async disconnect(): Promise<void> {
    const client = this.client;
    this.client = null;
    if (client)
      await client
        .disconnect()
        .catch((error) =>
          console.error("Producer disconnect:", errorMessage(error)),
        );
  }
}
