import { createHash, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { ROOT } from "../../shared/assets.js";
import type { AuthEvent } from "../models.js";
import { validate } from "./events.js";
export function scenario(): AuthEvent[] {
  const digest = createHash("sha256")
    .update(readFileSync(`${ROOT}fixtures/evidence.txt`))
    .digest("hex");
  return ["required", "attempted", "submitted", "approved"].map(
    (status, index) => {
      const event: AuthEvent = {
        event_id: randomUUID(),
        event_type: "humata.prior_authorization.state_changed",
        schema_version: 1,
        source: "humata-demo",
        tenant_id: "demo-hospital",
        source_account_id: "H-ACCOUNT-001",
        source_encounter_id: "H-ENC-001",
        source_sequence: index + 1,
        occurred_at: `2026-10-01T10:0${index + 1}:00+00:00`,
        published_at: new Date().toISOString(),
        status: status as AuthEvent["status"],
        evidence: { uri: `humata://evidence/${digest}`, sha256: digest },
      };
      if (status === "approved") {
        Object.assign(event, {
          authorization_number: "AUTH-DEMO-2026",
          valid_from: "2026-10-01",
          valid_to: "2026-10-31",
        });
      }
      validate(event);
      return event;
    },
  );
}
