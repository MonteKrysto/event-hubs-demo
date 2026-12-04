import type {
  Encounter,
  OutboxPayload,
  WorkerStatus,
} from "../messaging/contracts.js";
export type SavedBatch = {
  request_id: string;
  application_id: string;
  payload: OutboxPayload;
  message_count: number;
  ordering_key: string | null;
  first_version: string | null;
  last_version: string | null;
};
export type SaveResult = {
  saved: number;
  request_id: string;
  duplicate: boolean;
  first_version?: string | null;
  last_version?: string | null;
};
export interface ApplicationRepository {
  enqueue(
    count: number,
    requestId?: string,
    identity?: Encounter,
  ): Promise<SaveResult>;
}
export interface SenderControl {
  status: WorkerStatus;
  setEnabled(enabled: boolean): Promise<void>;
}
