import type { Client, QueryResultRow } from "pg";
import type { LegacySnapshot } from "./models.js";
export async function readLegacy(
  client: Client,
  schema: string,
  topic: string,
): Promise<LegacySnapshot> {
  const exists = (
    await client.query<{ name: string | null }>(
      "SELECT to_regclass($1) AS name",
      [`${schema}.playground_controls`],
    )
  ).rows[0].name;
  const read = async <T extends QueryResultRow>(table: string): Promise<T[]> =>
    exists
      ? (
          await client.query<T>(`SELECT * FROM ${table} WHERE topic=$1`, [
            topic,
          ])
        ).rows
      : [];
  const optional = async <T extends QueryResultRow>(
    table: string,
  ): Promise<T[]> =>
    (
      await client.query<{ name: string | null }>(
        "SELECT to_regclass($1) AS name",
        [`${schema}.${table}`],
      )
    ).rows[0].name
      ? read<T>(table)
      : [];
  return {
    controls: await read("playground_controls"),
    groups: await read("playground_groups"),
    messages: await read("playground_messages"),
    received: await read("playground_received"),
    streams: await optional("playground_streams"),
    consumerStreams: await optional("playground_consumer_streams"),
  };
}
