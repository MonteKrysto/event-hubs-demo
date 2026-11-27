import type { Queryable } from "../../infrastructure/postgres/database.js";
import type { ScenarioRow, ScenarioProfile } from "../models.js";

import { randomUUID } from "node:crypto";

import { newEncounterDetails } from "./samples.js";
import { DemoError } from "./error.js";
import type { DemoService } from "./service.js";

export async function createScenario(
  client: Queryable,
  profile: ScenarioProfile = {},
  activate = true,
): Promise<ScenarioRow> {
  const id = randomUUID();
  const suffix = id.slice(0, 8).toUpperCase();
  const identity = {
    tenant_id: "demo-hospital",
    source_account_id: `H-ACCOUNT-${suffix}`,
    source_encounter_id: `H-ENC-${suffix}`,
    account_id: `FLOW-ACCOUNT-${suffix}`,
    encounter_id: `FLOW-ENC-${suffix}`,
  };
  const claim = {
    claim_id: `CLAIM-${suffix}`,
    tenant_id: identity.tenant_id,
    account_id: identity.account_id,
    encounter_id: identity.encounter_id,
    status: profile.claim_status || "denied",
    denial_reason:
      profile.claim_status && profile.claim_status !== "denied"
        ? null
        : profile.denial_reason || "missing_authorization",
    service_date: profile.service_date || "2026-10-15",
  };
  const result = await client.query<ScenarioRow>(
    "INSERT INTO ui_scenarios (id,identity,claim,details) VALUES ($1,$2,$3,$4) RETURNING *",
    [id, identity, claim, { ...newEncounterDetails(suffix), ...profile }],
  );
  if (activate)
    await client.query<ScenarioRow>(
      "INSERT INTO ui_state (name,scenario_id) VALUES ('active',$1) ON CONFLICT (name) DO UPDATE SET scenario_id=EXCLUDED.scenario_id",
      [id],
    );
  return result.rows[0];
}

export async function activeScenario(
  service: DemoService,
): Promise<ScenarioRow> {
  return service.history.transaction(async (client) => {
    await client.query<ScenarioRow>(
      "SELECT pg_advisory_xact_lock(hashtext('fiber-ui-active'))",
    );
    const result = await client.query<ScenarioRow>(
      "SELECT s.* FROM ui_scenarios s JOIN ui_state a ON a.scenario_id=s.id WHERE a.name='active'",
    );
    return result.rows[0] || service.createScenario(client);
  });
}

export async function startScenario(
  service: DemoService,
): Promise<ScenarioRow> {
  return service.history.transaction(async (client) => {
    await client.query<ScenarioRow>(
      "SELECT pg_advisory_xact_lock(hashtext('fiber-ui-active'))",
    );
    return service.createScenario(client);
  });
}

export async function selectScenario(
  service: DemoService,
  id: string,
): Promise<ScenarioRow> {
  return service.history.transaction(async (client) => {
    await client.query<ScenarioRow>(
      "SELECT pg_advisory_xact_lock(hashtext('fiber-ui-active'))",
    );
    const selected = await service.getScenario(client, id);
    await client.query<ScenarioRow>(
      "INSERT INTO ui_state (name,scenario_id) VALUES ('active',$1) ON CONFLICT (name) DO UPDATE SET scenario_id=EXCLUDED.scenario_id",
      [id],
    );
    return selected;
  });
}

export async function getScenario(
  client: Queryable,
  id: string,
  lock = false,
): Promise<ScenarioRow> {
  if (
    !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(id)
  )
    throw new DemoError("Invalid scenario identifier.");
  const result = await client.query<ScenarioRow>(
    `SELECT * FROM ui_scenarios WHERE id=$1${lock ? " FOR UPDATE" : ""}`,
    [id],
  );
  if (!result.rowCount)
    throw new DemoError("This scenario could not be found.", 404);
  return result.rows[0];
}
