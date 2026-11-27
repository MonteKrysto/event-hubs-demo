import type {
  GroupRow,
  MessageRow,
  ReceivedMessage,
  StreamSnapshot,
} from "../../messaging/contracts.js";
export type LegacySnapshot = {
  controls: { producer_enabled: boolean }[];
  groups: GroupRow[];
  messages: MessageRow[];
  received: (ReceivedMessage & {
    topic: string;
    group_id: string;
    ordering_key?: string | null;
    source_version?: string | null;
  })[];
  streams: StreamSnapshot[];
  consumerStreams: {
    topic: string;
    group_id: string;
    ordering_key: string;
    last_version: string;
  }[];
};
export type ImportResult =
  | { skipped: true }
  | { messages: number; received: number };
