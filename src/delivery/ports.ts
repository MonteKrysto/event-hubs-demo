import type {
  Consumer,
  ConsumerConfig,
  Producer,
  ProducerConfig,
} from "kafkajs";
import type {
  GroupRow,
  IncomingRecord,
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
export interface ConsumerRepository {
  readonly topic: string;
  claimWorkers(): Promise<void>;
  releaseWorkers(): void;
  groups(): Promise<GroupRow[]>;
  setGroup(id: string, enabled: boolean): Promise<void>;
  receive(id: string, record: IncomingRecord): Promise<void>;
}
export type GroupState = GroupRow &
  WorkerStatus & {
    client: ConsumerClient | null;
    retryAt: number;
    needsDisconnect?: boolean;
  };
