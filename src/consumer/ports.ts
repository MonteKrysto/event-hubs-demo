import type { GroupSnapshot } from "../messaging/contracts.js";
export type ConsumerSnapshot = {
  topic: string;
  groups: (GroupSnapshot & { application_counts: Record<string, number> })[];
};
export interface ConsumerMonitor {
  snapshot(): Promise<ConsumerSnapshot>;
  setGroup(id: string, enabled: boolean): Promise<unknown>;
}
