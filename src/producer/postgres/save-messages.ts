import type { PoolClient } from "pg";
import { randomUUID } from "node:crypto";
import type { Encounter, OutboxPayload } from "../../messaging/contracts.js";
import type { SavedBatch, SaveResult } from "../ports.js";
import { encounter, orderingKey, invalid } from "../../messaging/ordering.js";
import type { AppStore } from "./store.js";
export async function enqueue(
  store: AppStore,
  count: number,
  requestId: string = randomUUID(),
  identity?: Encounter,
): Promise<SaveResult> {
  if (
    typeof requestId !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
      requestId,
    )
  )
    throw invalid("Provide a UUID request_id.");
  if (![1, 100].includes(count)) throw invalid("Choose 1 or 100 messages.");
  const target = encounter(identity),
    key = orderingKey(store.applicationId, target);
  const payload: OutboxPayload = {
    messages: [],
    application_id: store.applicationId,
    request_id: requestId.toLowerCase(),
  };
  return store.transaction(async (client) => {
    // Lock the command before allocating versions; uncertain retries must not allocate a new sequence.
    await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [
      `app-command:${store.schema}:${payload.request_id}`,
    ]);
    const existing = await existingSave(client, payload, count, key);
    if (existing) return existing;
    const last = await allocateVersions(
        client,
        store.applicationId,
        target,
        count,
      ),
      first = BigInt(last) - BigInt(count) + 1n;
    payload.messages = Array.from({ length: count }, (_, index) => ({
      id: randomUUID(),
      ...target,
      version: String(first + BigInt(index)),
      text: `Update ${first + BigInt(index)} for ${target.encounter_id}`,
    }));
    await saveRecords(client, payload, key, String(first), last);
    return {
      saved: count,
      request_id: payload.request_id,
      duplicate: false,
      first_version: String(first),
      last_version: last,
    };
  });
}
async function existingSave(
  client: PoolClient,
  payload: OutboxPayload,
  count: number,
  key: string,
): Promise<SaveResult | null> {
  const existing = (
    await client.query<SavedBatch>(
      "SELECT * FROM app_outbox WHERE request_id=$1",
      [payload.request_id],
    )
  ).rows[0];
  if (!existing) return null;
  if (
    existing.application_id !== payload.application_id ||
    existing.message_count !== count ||
    existing.ordering_key !== key
  )
    throw invalid(
      "This request ID was already used for a different local save.",
      409,
    );
  return {
    saved: count,
    request_id: payload.request_id,
    duplicate: true,
    first_version: existing.first_version,
    last_version: existing.last_version,
  };
}
async function allocateVersions(
  client: PoolClient,
  applicationId: string,
  target: Encounter,
  count: number,
): Promise<string> {
  await client.query(
    "INSERT INTO app_streams(application_id,tenant_id,encounter_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
    [applicationId, target.tenant_id, target.encounter_id],
  );
  // The row remains locked until business records, versions, and the outbox commit together.
  return (
    await client.query<{ last_version: string }>(
      "UPDATE app_streams SET last_version=last_version+$4 WHERE application_id=$1 AND tenant_id=$2 AND encounter_id=$3 RETURNING last_version",
      [applicationId, target.tenant_id, target.encounter_id, count],
    )
  ).rows[0].last_version;
}
async function saveRecords(
  client: PoolClient,
  payload: OutboxPayload,
  key: string,
  first: string,
  last: string,
): Promise<void> {
  await client.query(
    "INSERT INTO app_outbox(request_id,application_id,payload,message_count,ordering_key,first_version,last_version) VALUES($1,$2,$3,$4,$5,$6,$7)",
    [
      payload.request_id,
      payload.application_id,
      payload,
      payload.messages.length,
      key,
      first,
      last,
    ],
  );
  for (const message of payload.messages)
    await client.query(
      "INSERT INTO app_messages(event_id,application_id,body,request_id,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7)",
      [
        message.id,
        payload.application_id,
        message.text,
        payload.request_id,
        message.tenant_id,
        message.encounter_id,
        message.version,
      ],
    );
}
