import type { AppStore } from "./store.js";
import { AppError } from "../../shared/errors.js";
export async function enabled(store: AppStore): Promise<boolean> {
  return (
    await store.pool.query<{ sender_enabled: boolean }>(
      "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
      [store.applicationId],
    )
  ).rows[0].sender_enabled;
}
export async function setEnabled(
  store: AppStore,
  enabled: boolean,
): Promise<void> {
  if (typeof enabled !== "boolean")
    throw new AppError("enabled must be true or false.");
  await store.pool.query(
    "UPDATE app_settings SET sender_enabled=$2 WHERE application_id=$1",
    [store.applicationId, enabled],
  );
}
