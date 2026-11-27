export type Timestamp = string | Date;
export type Encounter = { tenant_id: string; encounter_id: string };
export type IntakeMessage = {
  id: string;
  text: string;
  tenant_id?: string;
  encounter_id?: string;
  version?: string;
};
export type IntakeRequest = {
  application_id: string;
  request_id: string;
  messages: IntakeMessage[];
};
export type Acceptance = {
  request_id: string;
  accepted: number;
  newly_saved: number;
  duplicate: boolean;
  status: "accepted";
};
export type WorkerStatus = { status: string; error: string | null };
export type BrokerAck = { partition: number; baseOffset: string };
export type MessagePayload = {
  id: string;
  number: string;
  text: string;
  created_at: string;
  application_id?: string;
  tenant_id?: string;
  encounter_id?: string;
  version?: string;
};
export type MessageView = {
  sequence: string;
  event_id: string;
  application_id: string;
  body: string;
  created_at: Timestamp;
  tenant_id: string | null;
  encounter_id: string | null;
  source_version: string | null;
  attempts: number;
  last_error: string | null;
  sent_at?: Timestamp | null;
  partition_id?: number | null;
  kafka_offset?: string | null;
  handed_off_at?: Timestamp | null;
  stage?: "local" | "central" | "sent" | "handed_off";
};
export type MessageRow = MessageView & {
  topic: string;
  ordering_key: string | null;
  sent_at: Timestamp | null;
  next_attempt_at: Timestamp;
};
export type ReceivedMessage = {
  id: string;
  event_id: string;
  payload: MessagePayload;
  partition_id: number;
  kafka_offset: string;
  received_at: Timestamp;
  applied_at: Timestamp | null;
  applied_order: string | null;
};
export type ConsumerStream = Encounter & {
  application_id: string;
  ordering_key: string;
  last_version: string;
  buffered: number;
};
export type GroupRow = {
  topic: string;
  group_id: string;
  label: string;
  enabled: boolean;
};
export type GroupSnapshot = GroupRow & {
  received: number;
  waiting: number;
  buffered: number;
  messages: ReceivedMessage[];
  streams: ConsumerStream[];
  status?: string;
  error?: string | null;
};
export type StreamSnapshot = Encounter & {
  topic: string;
  application_id: string;
  ordering_key: string;
  published_version: string;
  expected_version: string;
  next_queued_version: string | null;
};
export type IntakeSnapshot = {
  topic: string;
  producer_enabled: boolean;
  counts: { created: number; sent: number; queued: number };
  messages: MessageRow[];
  groups: GroupSnapshot[];
  ordering: StreamSnapshot[];
};
export type RuntimeSnapshot = IntakeSnapshot & { producer: WorkerStatus };
export type IncomingRecord = {
  topic: string;
  partition: number;
  message: { value: Buffer | null; key: Buffer | null; offset: string };
};
