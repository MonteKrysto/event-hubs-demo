import { AppError } from "../shared/errors.js";
import type { Encounter } from "./contracts.js";
export const DEFAULT_ENCOUNTER: Encounter = {
  tenant_id: "demo-customer",
  encounter_id: "encounter-1001",
};
const identifier = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$/;
export const invalid = (message: string, status = 400) =>
  new AppError(message, status);
export { isRecord } from "../shared/validation.js";
import { isRecord } from "../shared/validation.js";
export function encounter(input: unknown = DEFAULT_ENCOUNTER): Encounter {
  if (
    !isRecord(input) ||
    typeof input.tenant_id !== "string" ||
    typeof input.encounter_id !== "string" ||
    !identifier.test(input.tenant_id) ||
    !identifier.test(input.encounter_id)
  )
    throw invalid("Provide valid tenant_id and encounter_id values.");
  return { tenant_id: input.tenant_id, encounter_id: input.encounter_id };
}
export function orderedFields(
  message: unknown,
  { legacy = false } = {},
): (Encounter & { version: string }) | null {
  if (!isRecord(message)) throw invalid("Provide a message object.");
  if (
    legacy &&
    ["tenant_id", "encounter_id", "version"].every(
      (field) => message[field] === undefined,
    )
  )
    return null;
  const identity = encounter(message);
  if (
    typeof message.version !== "string" ||
    !/^[1-9][0-9]{0,18}$/.test(message.version) ||
    BigInt(message.version) > 9223372036854775807n
  )
    throw invalid(
      "Every ordered message needs a positive 64-bit version encoded as a decimal string.",
    );
  return { ...identity, version: message.version };
}
// One authoritative version sequence for each source application, tenant, and encounter.
export const orderingKey = (applicationId: string, identity: Encounter) =>
  JSON.stringify([applicationId, identity.tenant_id, identity.encounter_id]);
