import type {
  AuthEvent,
  Crosswalk,
  Claim,
  FlowDecision,
  Interpretation,
} from "../models.js";
const sourceIdentity = (
  row: Pick<
    AuthEvent,
    "tenant_id" | "source_account_id" | "source_encounter_id"
  >,
) => [row.tenant_id, row.source_account_id, row.source_encounter_id];
const flowIdentity = (
  row: Pick<Crosswalk, "tenant_id" | "account_id" | "encounter_id">,
) => [row.tenant_id, row.account_id, row.encounter_id];

export function interpret(
  events: AuthEvent[],
  crosswalk: Crosswalk[],
  claims: Claim[],
): Interpretation {
  const mappings = new Map<string, Crosswalk>();
  for (const row of crosswalk) {
    const key = JSON.stringify(sourceIdentity(row));
    if (mappings.has(key)) throw new Error(`Ambiguous crosswalk for ${key}`);
    mappings.set(key, row);
  }
  const latest = new Map<string, AuthEvent>();
  for (const event of events) {
    const key = JSON.stringify(sourceIdentity(event));
    if (
      !latest.has(key) ||
      event.source_sequence > latest.get(key)!.source_sequence
    )
      latest.set(key, event);
  }
  const unresolved = [];
  const canonical = new Map<string, AuthEvent>();
  for (const [key, event] of latest) {
    const mapping = mappings.get(key);
    if (!mapping) {
      unresolved.push({
        event_id: event.event_id,
        reason: "missing_crosswalk",
        source_identity: sourceIdentity(event),
      });
      continue;
    }
    const identity = JSON.stringify(flowIdentity(mapping));
    if (canonical.has(identity))
      throw new Error(
        `Multiple source encounters map to ${identity}; manual identity resolution required`,
      );
    canonical.set(identity, event);
  }
  const decisions = claims.map((claim) =>
    evaluateClaim(claim, canonical.get(JSON.stringify(flowIdentity(claim)))),
  );
  return { decisions, unresolved_identities: unresolved };
}
function evaluateClaim(
  claim: Claim,
  event: AuthEvent | undefined,
): FlowDecision {
  const { status: claimStatus, ...claimContext } = claim;
  if (claimStatus && claimStatus !== "denied")
    return {
      ...claimContext,
      claim_status: claimStatus,
      recommendation: "not_applicable",
      reason: `This claim is ${claimStatus}; there is no denial to evaluate`,
    };
  const decision: FlowDecision = {
    ...claimContext,
    ...(claimStatus ? { claim_status: claimStatus } : {}),
    recommendation: "manual_review",
    reason: "No mapped authorization history",
  };
  if (event) {
    Object.assign(decision, {
      status: event.status,
      event_id: event.event_id,
      evidence: event.evidence,
      reason: `Latest authorization status is ${event.status}`,
    });
    if (event.status === "approved") {
      decision.authorization_number = event.authorization_number;
      if (claim.denial_reason !== "missing_authorization") {
        const reason =
          (
            {
              service_not_covered: "the service not being covered",
              eligibility: "coverage eligibility",
            } as Record<string, string>
          )[claim.denial_reason || ""] || "a different issue";
        decision.reason = `The denial concerns ${reason}. An authorization approval alone does not address that denial reason`;
      } else if (
        event.valid_from! <= claim.service_date &&
        claim.service_date <= event.valid_to!
      ) {
        Object.assign(decision, {
          recommendation: "dispute_candidate",
          reason:
            "Approval covers the service date; review the source evidence before disputing",
        });
      } else {
        decision.reason =
          "The approval dates do not cover the claim’s service date";
      }
    }
  }
  return decision;
}
