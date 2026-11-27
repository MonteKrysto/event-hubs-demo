import type {
  Acceptance,
  Encounter,
  IntakeRequest,
  MessageView,
  RuntimeSnapshot,
  Timestamp,
  WorkerStatus,
} from "../messaging/contracts.js";
export type OutboxBatch = {
  request_id: string;
  application_id: string;
  payload: IntakeRequest;
  message_count: number;
  ordering_key: string | null;
  first_version: string | null;
  last_version: string | null;
  created_at: Timestamp;
  handed_off_at: Timestamp | null;
  attempts: number;
  last_error: string | null;
};
export type LocalSnapshot = {
  application_id: string;
  enabled: boolean;
  counts: { created: number; pending: number; handed_off: number };
  messages: MessageView[];
  streams: (Encounter & { last_version: string })[];
};
export type SaveResult = {
  saved: number;
  request_id: string;
  duplicate: boolean;
  first_version?: string | null;
  last_version?: string | null;
};
export interface IntakePort {
  submit(request: IntakeRequest): Promise<Acceptance>;
  submitLegacy(request: IntakeRequest): Promise<Acceptance>;
  snapshot(): Promise<RuntimeSnapshot>;
  setProducer(enabled: boolean): Promise<unknown>;
  setGroup(id: string, enabled: boolean): Promise<unknown>;
}
export interface OutboxRepository {
  claimSender(): Promise<void>;
  releaseSender(): void;
  enabled(): Promise<boolean>;
  setEnabled(enabled: boolean): Promise<void>;
  next(): Promise<OutboxBatch | null>;
  attempt(id: string): Promise<void>;
  handedOff(id: string): Promise<void>;
  failed(id: string, error: unknown): Promise<void>;
}
export interface ApplicationRepository extends OutboxRepository {
  enqueue(
    count: number,
    requestId?: string,
    identity?: Encounter,
  ): Promise<SaveResult>;
  snapshot(): Promise<LocalSnapshot>;
}
export interface SenderControl {
  status: WorkerStatus;
  setEnabled(enabled: boolean): Promise<void>;
}
