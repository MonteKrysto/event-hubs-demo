import type {
  Consumer,
  ConsumerConfig,
  Producer,
  ProducerConfig,
} from "kafkajs";
import type {
  BrokerAck,
  GroupRow,
  IncomingRecord,
  IntakeSnapshot,
  MessagePayload,
  MessageRow,
  WorkerStatus,
} from "../messaging/contracts.js";
export type ProducerClient = Pick<Producer, "connect" | "disconnect" | "send">;
export type ConsumerClient = Pick<
  Consumer,
  | "events"
  | "on"
  | "connect"
  | "subscribe"
  | "run"
  | "commitOffsets"
  | "stop"
  | "disconnect"
>;
export type KafkaFactory = (
  id?: string,
  retries?: number,
) => {
  producer(config?: ProducerConfig): ProducerClient;
  consumer(config: ConsumerConfig): ConsumerClient;
};
export interface DeliveryRepository {
  readonly topic: string;
  claimWorkers(): Promise<void>;
  releaseWorkers(): void;
  controls(): Promise<{ producer_enabled: boolean }>;
  setProducer(enabled: boolean): Promise<void>;
  groups(): Promise<GroupRow[]>;
  setGroup(id: string, enabled: boolean): Promise<void>;
  next(): Promise<MessageRow | null>;
  attempt(id: string): Promise<void>;
  sent(id: string, ack: BrokerAck): Promise<void>;
  failed(id: string, error: unknown): Promise<void>;
  key(row: MessageRow): string;
  payload(row: MessageRow): MessagePayload;
  receive(id: string, record: IncomingRecord): Promise<void>;
  snapshot(): Promise<IntakeSnapshot>;
  resetRetries(): Promise<void>;
}
export type GroupState = GroupRow &
  WorkerStatus & {
    client: ConsumerClient | null;
    retryAt: number;
    needsDisconnect?: boolean;
  };
