import { randomUUID } from "node:crypto";
import type { Encounter, IntakeRequest } from "./contracts.js";
export function demoRequest(
  count: number,
  identity: Encounter = {
    tenant_id: "demo-customer",
    encounter_id: `example-${randomUUID()}`,
  },
): IntakeRequest {
  if (![1, 100].includes(count))
    throw Object.assign(new Error("Choose 1 or 100 messages."), {
      status: 400,
    });
  return {
    application_id: "demo-producer",
    request_id: randomUUID(),
    messages: Array.from({ length: count }, (_, index) => ({
      id: randomUUID(),
      text: "Hello from the application",
      ...identity,
      version: String(index + 1),
    })),
  };
}
