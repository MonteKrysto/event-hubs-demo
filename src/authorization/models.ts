import type { Event, Decision, Snapshot } from "./contracts.js";
import type { Timestamp } from "../messaging/contracts.js";
export type AuthEvent = Event;
export type Crosswalk = Snapshot["scenario"]["identity"];
export type Claim = Snapshot["scenario"]["claim"];
export type ScenarioRow = Omit<Snapshot["scenario"], "created_at"> & {
  created_at: Timestamp;
};
export type ScenarioProfile = NonNullable<ScenarioRow["details"]> & {
  claim_status?: Claim["status"];
  denial_reason?: string | null;
  service_date?: string;
};
export type AuthInput = {
  status: string;
  authorization_number?: unknown;
  valid_from?: string;
  valid_to?: string;
};
export type AuthHistoryRow = {
  ingest_id: string;
  event_id: string;
  payload: AuthEvent;
  received_at: Timestamp;
  topic: string;
  partition_id: number;
  kafka_offset: string;
};
export type PublicationRow = {
  event_id: string;
  scenario_id: string;
  source_sequence: string;
  event: AuthEvent;
  publication_state: "pending" | "published" | "unconfirmed";
  acknowledgment: PublicationAck | null;
  error: string | null;
};
export type PublicationAck = {
  topic: string;
  partition: number;
  offset: string;
};
export type Publisher = (
  events: AuthEvent[],
  options?: { duplicate?: boolean; topic?: string },
) => Promise<PublicationAck[]>;
export type FlowDecision = Decision &
  Omit<Claim, "status"> & { claim_status?: Claim["status"] };
export type Interpretation = {
  decisions: FlowDecision[];
  unresolved_identities: {
    event_id: string;
    reason: string;
    source_identity: string[];
  }[];
};
export type PullRow = {
  id: string;
  scenario_id: string;
  events: AuthHistoryRow[];
  pulled_at: Timestamp;
};
export type ReviewRow = {
  id: string;
  pull_id: string;
  decision: FlowDecision;
  reviewed_at: Timestamp;
};
export type Location = { topic: string; partition: number; offset: string };
export type Receipt = {
  id: string;
  event_id: string | null;
  topic: string;
  partition_id: number;
  kafka_offset: string;
  result: string;
};
export type EventDelivery = {
  event: AuthEvent;
  acknowledgment?: PublicationAck;
  webhook?: unknown;
};
export type SampleSeedResult = { encounters: number; events_published: number };
