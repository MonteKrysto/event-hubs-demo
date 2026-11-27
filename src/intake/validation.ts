import type { IntakeMessage } from "../messaging/contracts.js";
import { isRecord, invalid, orderedFields } from "../messaging/ordering.js";
export type NormalizedRequest = {
  applicationId: string;
  requestId: string;
  messages: IntakeMessage[];
};
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export function normalizeRequest(input: unknown): NormalizedRequest {
  if (
    !isRecord(input) ||
    typeof input.application_id !== "string" ||
    !/^[a-z][a-z0-9._-]{0,63}$/.test(input.application_id)
  )
    throw invalid("Provide a valid application_id.");
  if (typeof input.request_id !== "string" || !uuid.test(input.request_id))
    throw invalid(
      "Provide a UUID request_id and reuse it when retrying this request.",
    );
  if (
    !Array.isArray(input.messages) ||
    input.messages.length < 1 ||
    input.messages.length > 100
  )
    throw invalid("Provide between 1 and 100 messages.");
  const messages = input.messages.map((message: unknown): IntakeMessage => {
    if (
      !isRecord(message) ||
      typeof message.id !== "string" ||
      !uuid.test(message.id) ||
      typeof message.text !== "string" ||
      !message.text.trim() ||
      Buffer.byteLength(message.text) > 2048
    )
      throw invalid(
        "Every message needs a UUID id and nonempty text of at most 2048 bytes.",
      );
    return {
      id: message.id.toLowerCase(),
      text: message.text,
      ...(orderedFields(message, { legacy: true }) || {}),
    };
  });
  if (new Set(messages.map((m) => m.id)).size !== messages.length)
    throw invalid("Message IDs within a batch must be unique.");
  return {
    applicationId: input.application_id,
    requestId: input.request_id.toLowerCase(),
    messages,
  };
}
