import type { IntegrationDemo } from "./service.js";
import type { RecoveryResult } from "./models.js";
import { DemoError } from "../demo/error.js";
import { errorMessage } from "../../shared/errors.js";
export async function claimRecovery(
  integration: IntegrationDemo,
  id: string,
  token: string,
): Promise<string> {
  await integration.history.pool.query(
    "INSERT INTO integration_state(scenario_id) VALUES($1) ON CONFLICT DO NOTHING",
    [id],
  );
  const owned = (
    await integration.history.pool.query<{ recovery_cursor: string }>(
      `UPDATE integration_state SET recovery_token=$2,recovery_until=clock_timestamp()+interval '30 seconds',last_recovery_attempt_at=clock_timestamp()
  WHERE scenario_id=$1 AND (recovery_until IS NULL OR recovery_until<clock_timestamp()) RETURNING recovery_cursor`,
      [id, token],
    )
  ).rows[0];
  if (!owned)
    throw new DemoError(
      "An API check is already running for this encounter.",
      409,
    );
  return owned.recovery_cursor;
}
export async function finishRecovery(
  integration: IntegrationDemo,
  id: string,
  token: string,
  result: RecoveryResult,
  through: string | undefined,
): Promise<void> {
  await integration.history.transaction(async (client) => {
    const updated = await client.query(
      `UPDATE integration_state SET last_recovery_at=CASE WHEN recovery_cursor=$3::bigint THEN clock_timestamp() ELSE last_recovery_at END,
   recovery_error=NULL,recovery_token=NULL,recovery_until=NULL WHERE scenario_id=$1 AND recovery_token=$2 RETURNING scenario_id`,
      [id, token, through],
    );
    if (!updated.rowCount)
      throw new DemoError("Another API check now owns this bookmark.", 409);
    await integration.activity(
      client,
      id,
      null,
      "api_checked",
      `API check saved ${result.recovered} missing update${result.recovered === 1 ? "" : "s"}; ${result.duplicates} already received. Bookmark: ${result.cursor}${result.caught_up ? "" : " (more pages remain)"}.`,
    );
  });
}
export async function failRecovery(
  integration: IntegrationDemo,
  id: string,
  token: string,
  error: unknown,
): Promise<never> {
  await integration.history.transaction(async (client) => {
    const updated = await client.query(
      "UPDATE integration_state SET recovery_error=$3,recovery_token=NULL,recovery_until=NULL WHERE scenario_id=$1 AND recovery_token=$2 RETURNING scenario_id",
      [id, token, errorMessage(error)],
    );
    if (updated.rowCount)
      await integration.activity(
        client,
        id,
        null,
        "api_failed",
        errorMessage(error),
      );
  });
  if (error instanceof DemoError) throw error;
  const failure = new DemoError(errorMessage(error), 502);
  failure.simulated = !(await integration.state(integration.history.pool, id))
    .api_available;
  throw failure;
}
