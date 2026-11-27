import { assetUrl } from "../../shared/assets.js";
import { createHash } from "node:crypto";

import { demoEvidence } from "./evidence.js";
import { readFileSync } from "node:fs";

import { DemoError } from "./error.js";
import type { DemoService } from "./service.js";

export async function evidence(
  service: DemoService,
  id: string,
  eventId: string,
) {
  const current = await service.getScenario(service.history.pool, id);
  if (
    !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(
      eventId,
    )
  )
    throw new DemoError("Invalid event identifier.");
  const i = current.identity;
  const result = await service.history.pool.query(
    "SELECT payload FROM events WHERE event_id=$1 AND tenant_id=$2 AND source_account_id=$3 AND source_encounter_id=$4",
    [eventId, i.tenant_id, i.source_account_id, i.source_encounter_id],
  );
  if (!result.rowCount)
    throw new DemoError(
      "The source event is not available in this scenario’s saved history.",
      404,
    );
  const event = result.rows[0].payload;
  const generated = demoEvidence(event);
  if (
    generated.reference.sha256 === event.evidence.sha256 &&
    generated.reference.uri === event.evidence.uri
  ) {
    return {
      content: generated.content,
      kind: "decision-document",
      status: event.status,
      event_id: eventId,
      sha256: generated.reference.sha256,
    };
  }
  const legacy = readFileSync(assetUrl("fixtures/evidence.txt"), "utf8");
  const legacyHash = createHash("sha256").update(legacy).digest("hex");
  if (
    event.evidence.sha256 === legacyHash &&
    event.evidence.uri === `humata://evidence/${legacyHash}`
  ) {
    return {
      content: legacy,
      kind: "legacy-fixture",
      status: event.status,
      event_id: eventId,
      sha256: legacyHash,
    };
  }
  throw new DemoError(
    "This evidence reference cannot be resolved by the local demo.",
    404,
  );
}
