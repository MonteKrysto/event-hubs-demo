import type { PoolClient } from "pg";
import { isDeepStrictEqual } from "node:util";
import type {
  Acceptance,
  Encounter,
  IntakeMessage,
  MessageRow,
} from "../../messaging/contracts.js";
import { invalid, orderingKey } from "../../messaging/ordering.js";
import { normalizeRequest, type NormalizedRequest } from "../validation.js";
import type { MessageStore } from "./store.js";

export async function accept(
  store: MessageStore,
  input: unknown,
  { allowLegacy = false } = {},
): Promise<Acceptance> {
  const request = normalizeRequest(input);
  return store.transaction(async (client) => {
    const repeated = await reserveRequest(client, store.topic, request);
    if (repeated) return acknowledgment(request, 0);
    await lockStreams(client, store.topic, request);
    let saved = 0;
    for (const message of request.messages)
      saved += await saveMessage(
        client,
        store.topic,
        request.applicationId,
        message,
        allowLegacy,
      );
    return acknowledgment(request, saved);
  });
}
function acknowledgment(request: NormalizedRequest, saved: number): Acceptance {
  return {
    request_id: request.requestId,
    accepted: request.messages.length,
    newly_saved: saved,
    duplicate: saved === 0,
    status: "accepted",
  };
}
async function reserveRequest(
  client: PoolClient,
  topic: string,
  request: NormalizedRequest,
): Promise<boolean> {
  const inserted = await client.query(
    "INSERT INTO intake_requests(topic,application_id,request_id,payload,accepted_count) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    [
      topic,
      request.applicationId,
      request.requestId,
      JSON.stringify(request.messages),
      request.messages.length,
    ],
  );
  if (inserted.rowCount) return false;
  const { rows } = await client.query<{ payload: IntakeMessage[] }>(
    "SELECT payload FROM intake_requests WHERE topic=$1 AND application_id=$2 AND request_id=$3",
    [topic, request.applicationId, request.requestId],
  );
  if (!isDeepStrictEqual(rows[0].payload, request.messages))
    throw invalid(
      "This request_id was already used with different messages.",
      409,
    );
  return true;
}
async function lockStreams(
  client: PoolClient,
  topic: string,
  request: NormalizedRequest,
): Promise<void> {
  const streams = new Map(
    request.messages
      .filter((m) => m.version)
      .map((m) => [orderingKey(request.applicationId, m as Encounter), m]),
  );
  for (const [key, message] of [...streams].sort(([a], [b]) =>
    a.localeCompare(b),
  )) {
    await client.query(
      "INSERT INTO playground_streams(topic,ordering_key,application_id,tenant_id,encounter_id) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
      [
        topic,
        key,
        request.applicationId,
        message.tenant_id,
        message.encounter_id,
      ],
    );
    await client.query(
      "SELECT 1 FROM playground_streams WHERE topic=$1 AND ordering_key=$2 FOR UPDATE",
      [topic, key],
    );
  }
}
async function saveMessage(
  client: PoolClient,
  topic: string,
  applicationId: string,
  message: IntakeMessage,
  allowLegacy: boolean,
): Promise<number> {
  const key = message.version
    ? orderingKey(applicationId, message as Encounter)
    : null;
  if (
    !allowLegacy &&
    !key &&
    !(
      await client.query(
        "SELECT 1 FROM playground_messages WHERE event_id=$1",
        [message.id],
      )
    ).rowCount
  )
    throw invalid("New messages require tenant_id, encounter_id, and version.");
  const inserted = await client.query(
    "INSERT INTO playground_messages(event_id,topic,body,application_id,ordering_key,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
    [
      message.id,
      topic,
      message.text,
      applicationId,
      key,
      message.tenant_id || null,
      message.encounter_id || null,
      message.version || null,
    ],
  );
  if (inserted.rowCount) return 1;
  const row = (
    await client.query<MessageRow>(
      "SELECT * FROM playground_messages WHERE event_id=$1",
      [message.id],
    )
  ).rows[0];
  if (!row)
    throw invalid(
      "This encounter version was already assigned to a different message ID.",
      409,
    );
  if (
    row.topic !== topic ||
    row.body !== message.text ||
    row.application_id !== applicationId ||
    row.ordering_key !== key ||
    row.source_version !== (message.version || null)
  )
    throw invalid(
      "A message ID was already used with different content, version, or application.",
      409,
    );
  return 0;
}
