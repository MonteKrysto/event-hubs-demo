import type {
  BrokerAck,
  MessagePayload,
  MessageView,
  StreamSnapshot,
} from "../messaging/contracts.js";
import type { ApplicationRepository } from "./ports.js";

export type Publication = MessageView & {
  request_id: string;
  ordering_key: string | null;
  broker_payload: MessagePayload | null;
};
export type PublicationSnapshot = {
  application_id: string;
  enabled: boolean;
  counts: { created: number; pending: number; sent: number };
  messages: MessageView[];
  streams: { tenant_id: string; encounter_id: string; last_version: string }[];
  ordering: StreamSnapshot[];
};
export interface PublicationRepository {
  readonly topic: string;
  claimSender(): Promise<void>;
  releaseSender(): void;
  enabled(): Promise<boolean>;
  setEnabled(enabled: boolean): Promise<void>;
  nextPublication(): Promise<Publication | null>;
  publicationAttempt(id: string): Promise<void>;
  published(id: string, ack: BrokerAck): Promise<void>;
  publicationFailed(id: string, error: unknown): Promise<void>;
  resetPublicationRetries(): Promise<void>;
  publicationSnapshot(): Promise<PublicationSnapshot>;
}
export type ProducerRepository = PublicationRepository & ApplicationRepository;
