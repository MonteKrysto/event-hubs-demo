import type { IncomingRecord, MessagePayload } from "./contracts.js";
import { orderedFields, orderingKey } from "./ordering.js";
import { isRecord } from "../shared/validation.js";
export function decodeMessage(
  expectedTopic: string,
  record: IncomingRecord,
): { payload: MessagePayload; key: string | null; version: string | null } {
  const parsed: unknown =
    record.message.value === null
      ? null
      : JSON.parse(record.message.value.toString());
  if (
    record.topic !== expectedTopic ||
    !isRecord(parsed) ||
    typeof parsed.id !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
      parsed.id,
    ) ||
    typeof parsed.number !== "string" ||
    !/^\d+$/.test(parsed.number) ||
    typeof parsed.text !== "string" ||
    typeof parsed.created_at !== "string" ||
    !Number.isFinite(Date.parse(parsed.created_at))
  )
    throw new Error(
      "Unexpected message in the learning topic; processing stopped without advancing the offset.",
    );
  const fields = orderedFields(parsed, { legacy: true });
  if (
    fields &&
    (typeof parsed.application_id !== "string" ||
      !/^[a-z][a-z0-9._-]{0,63}$/.test(parsed.application_id))
  )
    throw new Error("Ordered message has no valid application_id.");
  const key = fields
    ? orderingKey(parsed.application_id as string, fields)
    : null;
  if (key && record.message.key?.toString() !== key)
    throw new Error("Kafka key does not match the encounter ordering key.");
  return {
    payload: parsed as MessagePayload,
    key,
    version: fields?.version || null,
  };
}
