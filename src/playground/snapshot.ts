import type { ConsumerMonitor, ConsumerSnapshot } from "../consumer/ports.js";
import type {
  PublicationRepository,
  PublicationSnapshot,
} from "../producer/publication-ports.js";
import type { SenderControl } from "../producer/ports.js";
import { errorMessage } from "../shared/errors.js";

export type PlaygroundDependencies = {
  store: PublicationRepository;
  sender: SenderControl;
  consumers: ConsumerMonitor;
};
export class PlaygroundSnapshot {
  private latest: ConsumerSnapshot | null = null;
  private lastSeen: string | null = null;
  constructor(private readonly dependencies: PlaygroundDependencies) {}
  async read() {
    const { store, sender, consumers } = this.dependencies;
    const local = await store.publicationSnapshot();
    let available = true,
      error: string | null = null;
    try {
      const next = await consumers.snapshot();
      if (next.topic !== store.topic)
        throw new Error("Consumer monitor is observing a different topic.");
      this.latest = next;
      this.lastSeen = new Date().toISOString();
    } catch (failure) {
      available = false;
      error = errorMessage(failure);
    }
    return assemble(local, sender, store.topic, this.latest, {
      available,
      error,
      last_seen_at: this.lastSeen,
    });
  }
}
function assemble(
  local: PublicationSnapshot,
  sender: SenderControl,
  topic: string,
  remote: ConsumerSnapshot | null,
  consumer: {
    available: boolean;
    error: string | null;
    last_seen_at: string | null;
  },
) {
  return {
    topic,
    producer_enabled: local.enabled,
    producer: sender.status,
    counts: {
      created: local.counts.created,
      sent: local.counts.sent,
      queued: local.counts.pending,
    },
    messages: local.messages,
    ordering: local.ordering,
    local: {
      application_id: local.application_id,
      counts: local.counts,
      streams: local.streams,
    },
    consumer,
    groups: (remote?.groups || []).map((group) => ({
      ...group,
      received: group.application_counts[local.application_id] || 0,
      waiting: Math.max(
        0,
        local.counts.sent -
          (group.application_counts[local.application_id] || 0),
      ),
      messages: group.messages.filter(
        (message) => message.source_application_id === local.application_id,
      ),
    })),
    storage: { mode: "direct-kafka", owner: local.application_id },
  };
}
