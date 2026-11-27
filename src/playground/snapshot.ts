import type {
  RuntimeSnapshot,
  MessageView,
  WorkerStatus,
} from "../messaging/contracts.js";
import type {
  ApplicationRepository,
  IntakePort,
  LocalSnapshot,
  SenderControl,
} from "../producer/ports.js";
import { errorMessage } from "../shared/errors.js";
export type PlaygroundOptions = {
  localStore?: ApplicationRepository;
  sender?: SenderControl;
};
export type PlaygroundView = Omit<RuntimeSnapshot, "messages"> & {
  messages: MessageView[];
  local?: Omit<LocalSnapshot, "messages">;
  central?: {
    available: boolean;
    error: string | null;
    last_seen_at: string | null;
    producer_enabled: boolean;
    producer: WorkerStatus;
  };
  storage?: { mode: string; owner: string };
};
const empty: RuntimeSnapshot = {
  topic: "demo-messages",
  counts: { created: 0, sent: 0, queued: 0 },
  messages: [],
  groups: [],
  ordering: [],
  producer_enabled: true,
  producer: { status: "starting", error: null },
};
export class PlaygroundSnapshot {
  private centralState: RuntimeSnapshot | undefined;
  private centralSeen: string | null = null;
  constructor(
    private readonly intake: IntakePort,
    private readonly options: PlaygroundOptions,
  ) {}
  async read(): Promise<PlaygroundView> {
    const local = this.options.localStore
      ? await this.options.localStore.snapshot()
      : null;
    let available = true,
      centralError: string | null = null;
    try {
      this.centralState = await this.intake.snapshot();
      this.centralSeen = new Date().toISOString();
    } catch (error) {
      if (!local) throw error;
      available = false;
      centralError = errorMessage(error);
    }
    const central = this.centralState || empty;
    if (!local) return central;
    const { messages, ...localState } = local;
    return {
      ...central,
      messages: mergeMessages(central.messages, messages),
      producer_enabled: local.enabled,
      producer: this.options.sender?.status || central.producer,
      local: localState,
      central: {
        available,
        error: centralError,
        last_seen_at: this.centralSeen,
        producer_enabled: central.producer_enabled,
        producer: central.producer,
      },
      storage: { mode: "local-and-central", owner: local.application_id },
    };
  }
}
export function mergeMessages(
  central: MessageView[],
  local: MessageView[],
): MessageView[] {
  const messages = new Map<string, MessageView>(
    central.map((row) => [
      row.event_id,
      { ...row, stage: row.sent_at ? "sent" : "central" },
    ]),
  );
  for (const row of local) {
    const remote = messages.get(row.event_id);
    messages.set(row.event_id, {
      ...remote,
      ...row,
      sent_at: remote?.sent_at || null,
      partition_id: remote?.partition_id ?? null,
      kafka_offset: remote?.kafka_offset ?? null,
      last_error: row.handed_off_at
        ? remote?.last_error || null
        : row.last_error,
      stage: !row.handed_off_at
        ? "local"
        : remote?.sent_at
          ? "sent"
          : remote
            ? "central"
            : "handed_off",
    });
  }
  return [...messages.values()]
    .sort(
      (a, b) =>
        new Date(b.created_at).getTime() - new Date(a.created_at).getTime(),
    )
    .slice(0, 100);
}
