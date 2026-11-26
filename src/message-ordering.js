export const DEFAULT_ENCOUNTER = {
  tenant_id: "demo-customer",
  encounter_id: "encounter-1001",
};
const identifier = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$/;
export const invalid = (message, status = 400) =>
  Object.assign(new Error(message), { status });

export function encounter(input = DEFAULT_ENCOUNTER) {
  if (
    !input ||
    !identifier.test(input.tenant_id) ||
    !identifier.test(input.encounter_id) ||
    typeof input.tenant_id !== "string" ||
    typeof input.encounter_id !== "string"
  )
    throw invalid("Provide valid tenant_id and encounter_id values.");
  return { tenant_id: input.tenant_id, encounter_id: input.encounter_id };
}

export function orderedFields(message, { legacy = false } = {}) {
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

// Versions belong to one source application's tenant/encounter stream. JSON avoids ambiguous delimiters.
export const orderingKey = (applicationId, identity) =>
  JSON.stringify([applicationId, identity.tenant_id, identity.encounter_id]);
