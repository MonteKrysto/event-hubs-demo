import { Ajv2020 } from "ajv/dist/2020.js";
import { default as formatsModule } from "ajv-formats";

import { ROOT, readJson } from "../../shared/assets.js";
export { ROOT, readJson } from "../../shared/assets.js";
import type { AuthEvent } from "../models.js";
const ajv = new Ajv2020({ allErrors: true });
(formatsModule as unknown as (instance: Ajv2020) => void)(ajv);
const validateSchema = ajv.compile<AuthEvent>(
  readJson(`${ROOT}schemas/prior-authorization.v1.json`),
);

export class InvalidEvent extends Error {}

export function validate(event: unknown): asserts event is AuthEvent {
  if (!validateSchema(event)) {
    throw new InvalidEvent(
      ajv.errorsText(validateSchema.errors, { separator: "; " }),
    );
  }
  if (event.valid_from && event.valid_to && event.valid_from > event.valid_to) {
    throw new InvalidEvent("valid_from must be on or before valid_to");
  }
}

export function eventKey(
  event: Pick<AuthEvent, "tenant_id" | "source_encounter_id">,
) {
  // JSON avoids ambiguous delimiters. A tenant's encounter stays on one partition.
  return JSON.stringify([event.tenant_id, event.source_encounter_id]);
}
