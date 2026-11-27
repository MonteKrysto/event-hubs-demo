import type { Acceptance } from "../messaging/contracts.js";
export interface AcceptanceRepository {
  accept(
    input: unknown,
    options?: { allowLegacy?: boolean },
  ): Promise<Acceptance>;
  health(): Promise<void>;
}
