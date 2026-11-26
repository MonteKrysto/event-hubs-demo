import pg from "pg";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { MessageStore } from "./playground-store.js";

// A one-time, non-destructive import. The original PostgreSQL volume is retained.
export async function importLegacy(
  store,
  {
    connectionString = process.env.LEGACY_DATABASE_URL,
    schema = "public",
  } = {},
) {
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
    const { rows } = await legacy.query(
      "SELECT pg_try_advisory_lock(hashtext($1)) AS locked",
      [`playground-workers-${schema}-${store.topic}`],
    );
    if (!rows[0].locked)
      throw new Error(
        "Stop the old browser worker before importing its queue. Run make web to upgrade safely.",
      );
    await legacy.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    const exists = (
      await legacy.query("SELECT to_regclass($1) AS name", [
        `${schema}.playground_controls`,
      ])
    ).rows[0].name;
    const read = async (table) =>
      exists
        ? (
            await legacy.query(`SELECT * FROM ${table} WHERE topic=$1`, [
              store.topic,
            ])
          ).rows
        : [];
    const controls = await read("playground_controls");
    const messages = await read("playground_messages");
    const groups = await read("playground_groups");
    const received = await read("playground_received");
    const optional = async (table) =>
      (
        await legacy.query("SELECT to_regclass($1) AS name", [
          `${schema}.${table}`,
        ])
      ).rows[0].name
        ? read(table)
        : [];
    const streams = await optional("playground_streams");
    const consumerStreams = await optional("playground_consumer_streams");
    const result = await store.transaction(async (client) => {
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
      for (const row of controls)
        await client.query(
          "UPDATE playground_controls SET producer_enabled=$2 WHERE topic=$1",
          [store.topic, row.producer_enabled],
        );
      for (const row of groups)
        await client.query(
          `INSERT INTO playground_groups(topic,group_id,label,enabled) VALUES($1,$2,$3,$4) ON CONFLICT(topic,group_id) DO UPDATE SET label=EXCLUDED.label, enabled=EXCLUDED.enabled`,
          [store.topic, row.group_id, row.label, row.enabled],
        );
      for (const row of messages)
        await client.query(
          `INSERT INTO playground_messages(sequence,event_id,topic,body,created_at,sent_at,partition_id,kafka_offset,attempts,next_attempt_at,last_error,application_id,ordering_key,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
          [
            row.sequence,
            row.event_id,
            row.topic,
            row.body,
            row.created_at,
            row.sent_at,
            row.partition_id,
            row.kafka_offset,
            row.attempts,
            row.next_attempt_at,
            row.last_error,
            row.application_id || "demo-producer",
            row.ordering_key || null,
            row.tenant_id || null,
            row.encounter_id || null,
            row.source_version || null,
          ],
        );
      for (const row of received)
        await client.query(
          `INSERT INTO playground_received(id,topic,group_id,event_id,payload,partition_id,kafka_offset,received_at,ordering_key,source_version,applied_at,applied_order) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,CASE WHEN $11::timestamptz IS NULL THEN NULL ELSE COALESCE($12::bigint,nextval('playground_apply_order')) END)`,
          [
            row.id,
            row.topic,
            row.group_id,
            row.event_id,
            row.payload,
            row.partition_id,
            row.kafka_offset,
            row.received_at,
            row.ordering_key || null,
            row.source_version || null,
            row.ordering_key ? row.applied_at : row.received_at,
            row.applied_order || null,
          ],
        );
      for (const row of streams)
        await client.query(
          "INSERT INTO playground_streams(topic,ordering_key,application_id,tenant_id,encounter_id,published_version) VALUES($1,$2,$3,$4,$5,$6)",
          [
            row.topic,
            row.ordering_key,
            row.application_id,
            row.tenant_id,
            row.encounter_id,
            row.published_version,
          ],
        );
      for (const row of consumerStreams)
        await client.query(
          "INSERT INTO playground_consumer_streams(topic,group_id,ordering_key,last_version) VALUES($1,$2,$3,$4)",
          [row.topic, row.group_id, row.ordering_key, row.last_version],
        );
      for (const [table, column] of [
        ["playground_messages", "sequence"],
        ["playground_received", "id"],
      ]) {
        // Identifiers are fixed above. Set the next sequence above every preserved row.
        await client.query(
          `SELECT setval(pg_get_serial_sequence($1,$2), GREATEST(COALESCE((SELECT MAX(${column}) FROM ${table}),0),1), EXISTS(SELECT 1 FROM ${table}))`,
          [table, column],
        );
      }
      await client.query(
        "SELECT setval('playground_apply_order',GREATEST(COALESCE((SELECT MAX(applied_order) FROM playground_received),0),1),EXISTS(SELECT 1 FROM playground_received WHERE applied_order IS NOT NULL))",
      );
      const details = { messages: messages.length, received: received.length };
      await client.query(
        "INSERT INTO intake_imports(name,details) VALUES($1,$2)",
        [marker, details],
      );
      return details;
    });
    await legacy.query("COMMIT");
    return result;
  } finally {
    await legacy.end();
  }
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const store = await new MessageStore().init();
  try {
    console.log(
      "Central intake import:",
      JSON.stringify(await importLegacy(store)),
    );
  } finally {
    await store.close();
  }
}
