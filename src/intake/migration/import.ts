import pg from "pg";
import type { MessageStore } from "../postgres/store.js";
import { readLegacy } from "./read.js";
import { copyLegacy } from "./write.js";
import type { ImportResult, LegacySnapshot } from "./models.js";
export async function importLegacy(
  store: MessageStore,
  {
    connectionString = process.env.LEGACY_DATABASE_URL,
    schema = "public",
  } = {},
): Promise<ImportResult> {
  if (!/^[a-z_][a-z0-9_]*$/.test(schema))
    throw new Error("Invalid legacy schema.");
  const marker = `legacy-playground-v1:${store.topic}`;
  if (
    (
      await store.pool.query("SELECT 1 FROM intake_imports WHERE name=$1", [
        marker,
      ])
    ).rowCount
  )
    return { skipped: true };
  if (!connectionString)
    throw new Error(
      "Set LEGACY_DATABASE_URL for the first central intake migration.",
    );
  const legacy = new pg.Client({
    connectionString,
    connectionTimeoutMillis: 5000,
    options: `-c search_path=${schema}`,
  });
  await legacy.connect();
  try {
    const { rows } = await legacy.query<{ locked: boolean }>(
      "SELECT pg_try_advisory_lock(hashtext($1)) AS locked",
      [`playground-workers-${schema}-${store.topic}`],
    );
    if (!rows[0].locked)
      throw new Error(
        "Stop the old browser worker before importing its queue. Run make web to upgrade safely.",
      );
    await legacy.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    const data = await readLegacy(legacy, schema, store.topic),
      result = await importSnapshot(store, marker, data);
    await legacy.query("COMMIT");
    return result;
  } finally {
    await legacy.end();
  }
}
function importSnapshot(
  store: MessageStore,
  marker: string,
  data: LegacySnapshot,
): Promise<ImportResult> {
  return store.transaction(async (client) => {
    await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [
      `intake-import-${store.schema}-${store.topic}`,
    ]);
    if (
      (
        await client.query("SELECT 1 FROM intake_imports WHERE name=$1", [
          marker,
        ])
      ).rowCount
    )
      return { skipped: true };
    if (
      (
        await client.query(
          "SELECT 1 FROM playground_messages WHERE topic=$1 LIMIT 1",
          [store.topic],
        )
      ).rowCount
    )
      throw new Error(
        "Central intake already has messages but no import marker; refusing to merge histories automatically.",
      );
    await copyLegacy(client, store.topic, data);
    const details = {
      messages: data.messages.length,
      received: data.received.length,
    };
    await client.query(
      "INSERT INTO intake_imports(name,details) VALUES($1,$2)",
      [marker, details],
    );
    return details;
  });
}
