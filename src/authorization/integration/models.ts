import type { AuthEvent } from "../models.js";
import type { Timestamp } from "../../messaging/contracts.js";
export type IntegrationState = {
  scenario_id: string;
  receiver_available: boolean;
  publisher_paused: boolean;
  api_available: boolean;
  skip_next_webhook: boolean;
  automatic_recovery: boolean;
  recovery_cursor: string;
  last_recovery_at: Timestamp | null;
  last_recovery_attempt_at: Timestamp | null;
  recovery_error: string | null;
  recovery_token?: string | null;
};
export type SourcePage = {
  events: AuthEvent[];
  next_cursor: string;
  through: string;
  has_more: boolean;
};
export type RecoveryResult = {
  recovered: number;
  duplicates: number;
  pages: number;
  cursor: string;
  caught_up: boolean;
};
export type ReceiptResult = {
  result: "accepted" | "duplicate";
  event_id: string;
};
export const defaults: Omit<IntegrationState, "scenario_id"> = {
  receiver_available: true,
  publisher_paused: false,
  api_available: true,
  skip_next_webhook: false,
  automatic_recovery: false,
  recovery_cursor: "0",
  last_recovery_at: null,
  last_recovery_attempt_at: null,
  recovery_error: null,
};
