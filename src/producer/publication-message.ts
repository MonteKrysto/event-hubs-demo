import type { Publication } from "./publication-ports.js";
import type { MessagePayload } from "../messaging/contracts.js";

export function publicationPayload(message: Publication): MessagePayload {
  return (
    message.broker_payload ?? {
      id: message.event_id,
      number: message.sequence,
      text: message.body,
      application_id: message.application_id,
      created_at: new Date(message.created_at).toISOString(),
      ...(message.ordering_key
        ? {
            application_id: message.application_id,
            tenant_id: message.tenant_id!,
            encounter_id: message.encounter_id!,
            version: message.source_version!,
          }
        : {}),
    }
  );
}
export const publicationKey = (message: Publication): string =>
  message.ordering_key ||
  String(BigInt(publicationPayload(message).number) % 2n);
