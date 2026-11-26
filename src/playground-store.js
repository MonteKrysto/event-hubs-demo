import pg from "pg";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { orderedFields, orderingKey } from "./message-ordering.js";
import { demoRequest } from "./intake-client.js";

export const MESSAGE_TOPIC = process.env.PLAYGROUND_TOPIC || "demo-messages";
const sql = readFileSync(
  new URL("../db/playground.sql", import.meta.url),
  "utf8",
);

export class MessageStore {
  constructor({
    connectionString = process.env.DATABASE_URL,
    schema = process.env.DB_SCHEMA || "public",
    topic = MESSAGE_TOPIC,
  } = {}) {
    if (!/^[a-z_][a-z0-9_]*$/.test(schema))
      throw new Error("Invalid PostgreSQL schema");
    this.schema = schema;
    this.topic = topic;
    this.pool = new pg.Pool({
      connectionString,
      options: `-c search_path=${schema}`,
      max: 8,
      connectionTimeoutMillis: 5000,
    });
    this.pool.on("error", (error) =>
      console.error("Message database:", error.message),
    );
  }

  async transaction(work) {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const result = await work(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  async init() {
    await this.transaction(async (client) => {
      await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [
        `playground-init-${this.schema}`,
      ]);
      await client.query(`CREATE SCHEMA IF NOT EXISTS "${this.schema}"`);
      await client.query(sql);
      await client.query(
        "INSERT INTO playground_controls(topic) VALUES($1) ON CONFLICT DO NOTHING",
        [this.topic],
      );
      for (const [suffix, label] of [
        ["a", "Group A"],
        ["b", "Group B"],
      ]) {
        await client.query(
          `INSERT INTO playground_groups(topic,group_id,label) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`,
          [this.topic, `fiber-${this.topic}-${suffix}`, label],
        );
      }
    });
    return this;
  }

  // One web process owns the workers. A second process must not publish the same outbox concurrently.
  async claimWorkers() {
    const client = await this.pool.connect();
    try {
      const { rows } = await client.query(
        "SELECT pg_try_advisory_lock(hashtext($1)) AS locked",
        [`playground-workers-${this.schema}-${this.topic}`],
      );
      if (!rows[0].locked)
        throw new Error(
          "Another messaging demo already owns the workers for this database and topic.",
        );
      this.workerLock = client;
    } catch (error) {
      client.release();
      throw error;
    }
  }

  releaseWorkers() {
    if (this.workerLock) {
      this.workerLock.release(true);
      this.workerLock = null;
    }
  }

  async enqueue(count) {
    if (![1, 100].includes(count))
      throw Object.assign(new Error("Choose 1 or 100 messages."), {
        status: 400,
      });
    const result = await this.accept(demoRequest(count));
    return { saved: result.accepted };
  }

  async accept(input, { allowLegacy = false } = {}) {
    const invalid = (message, status = 400) =>
      Object.assign(new Error(message), { status });
    const uuid =
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    if (
      !input ||
      typeof input.application_id !== "string" ||
      !/^[a-z][a-z0-9._-]{0,63}$/.test(input.application_id)
    )
      throw invalid("Provide a valid application_id.");
    if (typeof input.request_id !== "string" || !uuid.test(input.request_id))
      throw invalid(
        "Provide a UUID request_id and reuse it when retrying this request.",
      );
    if (
      !Array.isArray(input.messages) ||
      input.messages.length < 1 ||
      input.messages.length > 100
    )
      throw invalid("Provide between 1 and 100 messages.");
    const messages = input.messages.map((message) => {
      if (
        !message ||
        typeof message.id !== "string" ||
        !uuid.test(message.id) ||
        typeof message.text !== "string" ||
        !message.text.trim() ||
        Buffer.byteLength(message.text) > 2048
      )
        throw invalid(
          "Every message needs a UUID id and nonempty text of at most 2048 bytes.",
        );
      const fields = orderedFields(message, { legacy: true });
      return {
        id: message.id.toLowerCase(),
        text: message.text,
        ...(fields || {}),
      };
    });
    if (new Set(messages.map((message) => message.id)).size !== messages.length)
      throw invalid("Message IDs within a batch must be unique.");
    const applicationId = input.application_id;
    const requestId = input.request_id.toLowerCase();
    return this.transaction(async (client) => {
      const request = await client.query(
        `INSERT INTO intake_requests(topic,application_id,request_id,payload,accepted_count) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`,
        [
          this.topic,
          applicationId,
          requestId,
          JSON.stringify(messages),
          messages.length,
        ],
      );
      if (!request.rowCount) {
        const { rows } = await client.query(
          "SELECT payload FROM intake_requests WHERE topic=$1 AND application_id=$2 AND request_id=$3",
          [this.topic, applicationId, requestId],
        );
        if (!isDeepStrictEqual(rows[0].payload, messages))
          throw invalid(
            "This request_id was already used with different messages.",
            409,
          );
        return {
          request_id: requestId,
          accepted: messages.length,
          newly_saved: 0,
          duplicate: true,
          status: "accepted",
        };
      }
      // Serialize conflicting versions per stream, in a fixed lock order for multi-stream requests.
      const streams = new Map(
        messages
          .filter((message) => message.version)
          .map((message) => [orderingKey(applicationId, message), message]),
      );
      for (const [key, message] of [...streams].sort(([a], [b]) =>
        a.localeCompare(b),
      )) {
        await client.query(
          "INSERT INTO playground_streams(topic,ordering_key,application_id,tenant_id,encounter_id) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
          [
            this.topic,
            key,
            applicationId,
            message.tenant_id,
            message.encounter_id,
          ],
        );
        await client.query(
          "SELECT 1 FROM playground_streams WHERE topic=$1 AND ordering_key=$2 FOR UPDATE",
          [this.topic, key],
        );
      }
      let saved = 0;
      for (const message of messages) {
        const key = message.version
          ? orderingKey(applicationId, message)
          : null;
        // An old uncertain request can still be acknowledged; new unsequenced events are rejected.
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
          throw invalid(
            "New messages require tenant_id, encounter_id, and version.",
          );
        const inserted = await client.query(
          `INSERT INTO playground_messages(event_id,topic,body,application_id,ordering_key,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`,
          [
            message.id,
            this.topic,
            message.text,
            applicationId,
            key,
            message.tenant_id || null,
            message.encounter_id || null,
            message.version || null,
          ],
        );
        if (inserted.rowCount) saved++;
        else {
          const row = (
            await client.query(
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
            row.topic !== this.topic ||
            row.body !== message.text ||
            row.application_id !== applicationId ||
            row.ordering_key !== key ||
            row.source_version !== (message.version || null)
          )
            throw invalid(
              "A message ID was already used with different content, version, or application.",
              409,
            );
        }
      }
      return {
        request_id: requestId,
        accepted: messages.length,
        newly_saved: saved,
        duplicate: saved === 0,
        status: "accepted",
      };
    });
  }

  payload(row) {
    return {
      id: row.event_id,
      number: row.sequence,
      text: row.body,
      created_at: new Date(row.created_at).toISOString(),
      ...(row.ordering_key
        ? {
            application_id: row.application_id,
            tenant_id: row.tenant_id,
            encounter_id: row.encounter_id,
            version: row.source_version,
          }
        : {}),
    };
  }

  async controls() {
    const { rows } = await this.pool.query(
      "SELECT * FROM playground_controls WHERE topic=$1",
      [this.topic],
    );
    return rows[0];
  }
  async setProducer(enabled) {
    if (typeof enabled !== "boolean")
      throw Object.assign(new Error("enabled must be true or false."), {
        status: 400,
      });
    await this.pool.query(
      "UPDATE playground_controls SET producer_enabled=$2 WHERE topic=$1",
      [this.topic, enabled],
    );
  }
  async groups() {
    return (
      await this.pool.query(
        "SELECT * FROM playground_groups WHERE topic=$1 ORDER BY group_id",
        [this.topic],
      )
    ).rows;
  }
  async setGroup(groupId, enabled) {
    if (typeof enabled !== "boolean")
      throw Object.assign(new Error("enabled must be true or false."), {
        status: 400,
      });
    const result = await this.pool.query(
      "UPDATE playground_groups SET enabled=$3 WHERE topic=$1 AND group_id=$2",
      [this.topic, groupId, enabled],
    );
    if (!result.rowCount)
      throw Object.assign(new Error("Unknown consumer group."), {
        status: 404,
      });
  }
  async next() {
    // Only the next source version can publish. A missing/retrying version blocks its own stream.
    return (
      (
        await this.pool.query(
          `SELECT m.* FROM playground_messages m
      LEFT JOIN playground_streams s ON s.topic=m.topic AND s.ordering_key=m.ordering_key
      WHERE m.topic=$1 AND m.sent_at IS NULL AND m.next_attempt_at <= clock_timestamp()
      AND (m.ordering_key IS NULL OR m.source_version=s.published_version::numeric+1)
      ORDER BY m.sequence LIMIT 1`,
          [this.topic],
        )
      ).rows[0] || null
    );
  }
  key(row) {
    return row.ordering_key || String(BigInt(row.sequence) % 2n);
  }
  async attempt(id) {
    await this.pool.query(
      "UPDATE playground_messages SET attempts=attempts+1 WHERE event_id=$1 AND topic=$2",
      [id, this.topic],
    );
  }
  async sent(id, ack) {
    await this.transaction(async (client) => {
      const row = (
        await client.query(
          "SELECT * FROM playground_messages WHERE event_id=$1 AND topic=$2 FOR UPDATE",
          [id, this.topic],
        )
      ).rows[0];
      if (!row || row.sent_at) return;
      if (row.ordering_key) {
        const stream = (
          await client.query(
            "SELECT published_version FROM playground_streams WHERE topic=$1 AND ordering_key=$2 FOR UPDATE",
            [this.topic, row.ordering_key],
          )
        ).rows[0];
        if (
          BigInt(row.source_version) !==
          BigInt(stream.published_version) + 1n
        )
          throw new Error(
            "Cannot acknowledge a later encounter version before its predecessor.",
          );
        await client.query(
          "UPDATE playground_streams SET published_version=$3 WHERE topic=$1 AND ordering_key=$2",
          [this.topic, row.ordering_key, row.source_version],
        );
      }
      await client.query(
        "UPDATE playground_messages SET sent_at=clock_timestamp(),partition_id=$3,kafka_offset=$4,last_error=NULL WHERE event_id=$1 AND topic=$2",
        [id, this.topic, ack.partition, ack.baseOffset],
      );
    });
  }
  async failed(id, error) {
    await this.pool.query(
      `UPDATE playground_messages SET last_error=$3, next_attempt_at=clock_timestamp()+LEAST(15,POWER(2,LEAST(attempts,4))) * interval '1 second' WHERE event_id=$1 AND topic=$2`,
      [id, this.topic, error.message],
    );
  }
  async receive(groupId, { topic, partition, message }) {
    const payload = JSON.parse(message.value.toString());
    if (
      topic !== this.topic ||
      typeof payload.id !== "string" ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
        payload.id,
      ) ||
      !/^\d+$/.test(payload.number) ||
      typeof payload.text !== "string" ||
      !Number.isFinite(Date.parse(payload.created_at))
    )
      throw new Error(
        "Unexpected message in the learning topic; processing stopped without advancing the offset.",
      );
    const fields = orderedFields(payload, { legacy: true });
    if (
      fields &&
      (typeof payload.application_id !== "string" ||
        !/^[a-z][a-z0-9._-]{0,63}$/.test(payload.application_id))
    )
      throw new Error("Ordered message has no valid application_id.");
    const key = fields ? orderingKey(payload.application_id, fields) : null;
    if (key && message.key?.toString() !== key)
      throw new Error("Kafka key does not match the encounter ordering key.");
    await this.transaction(async (client) => {
      let last = 0n;
      if (key) {
        await client.query(
          "INSERT INTO playground_consumer_streams(topic,group_id,ordering_key) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
          [topic, groupId, key],
        );
        last = BigInt(
          (
            await client.query(
              "SELECT last_version FROM playground_consumer_streams WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 FOR UPDATE",
              [topic, groupId, key],
            )
          ).rows[0].last_version,
        );
      }
      const result = await client.query(
        `INSERT INTO playground_received(topic,group_id,event_id,payload,partition_id,kafka_offset,ordering_key,source_version,applied_at,applied_order)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,CASE WHEN $7::text IS NULL THEN clock_timestamp() ELSE NULL END,CASE WHEN $7::text IS NULL THEN nextval('playground_apply_order') ELSE NULL END) ON CONFLICT DO NOTHING`,
        [
          topic,
          groupId,
          payload.id,
          payload,
          partition,
          message.offset,
          key,
          fields?.version || null,
        ],
      );
      if (!result.rowCount) {
        const row = (
          await client.query(
            "SELECT payload FROM playground_received WHERE topic=$1 AND group_id=$2 AND event_id=$3",
            [topic, groupId, payload.id],
          )
        ).rows[0];
        if (!row || !isDeepStrictEqual(row.payload, payload))
          throw new Error(
            "A message ID or encounter version was reused with different content.",
          );
      }
      if (key) {
        // The inbox is durable even if a version is missing. Apply only a contiguous prefix,
        // advancing business progress in this same transaction, then Kafka may advance its offset.
        while (last < 9223372036854775807n) {
          const applied = await client.query(
            "UPDATE playground_received SET applied_at=clock_timestamp(),applied_order=nextval('playground_apply_order') WHERE topic=$1 AND group_id=$2 AND ordering_key=$3 AND source_version=$4 AND applied_at IS NULL RETURNING event_id",
            [topic, groupId, key, String(last + 1n)],
          );
          if (!applied.rowCount) break;
          last++;
        }
        await client.query(
          "UPDATE playground_consumer_streams SET last_version=$4 WHERE topic=$1 AND group_id=$2 AND ordering_key=$3",
          [topic, groupId, key, String(last)],
        );
      }
    });
  }

  async snapshot() {
    // A consistent view prevents impossible counters while workers are saving acknowledgments.
    return this.transaction(async (client) => {
      await client.query(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
      );
      const counts = (
        await client.query(
          `SELECT COUNT(*)::int AS created, COUNT(sent_at)::int AS sent, COUNT(*) FILTER(WHERE sent_at IS NULL)::int AS queued FROM playground_messages WHERE topic=$1`,
          [this.topic],
        )
      ).rows[0];
      const messages = (
        await client.query(
          "SELECT * FROM playground_messages WHERE topic=$1 ORDER BY sequence DESC LIMIT 100",
          [this.topic],
        )
      ).rows;
      const groups = (
        await client.query(
          `SELECT g.*, (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NOT NULL) AS received,
        (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=g.topic AND r.group_id=g.group_id AND r.applied_at IS NULL) AS buffered,
        (SELECT COUNT(*)::int FROM playground_messages m WHERE m.topic=g.topic AND m.sent_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM playground_received r WHERE r.topic=m.topic AND r.group_id=g.group_id AND r.event_id=m.event_id AND r.applied_at IS NOT NULL)) AS waiting
        FROM playground_groups g WHERE g.topic=$1 ORDER BY g.group_id`,
          [this.topic],
        )
      ).rows;
      for (const group of groups) {
        group.messages = (
          await client.query(
            "SELECT * FROM playground_received WHERE topic=$1 AND group_id=$2 AND applied_at IS NOT NULL ORDER BY applied_order DESC LIMIT 100",
            [this.topic, group.group_id],
          )
        ).rows;
        group.streams = (
          await client.query(
            `SELECT c.ordering_key,c.last_version,c.ordering_key::jsonb->>0 AS application_id,c.ordering_key::jsonb->>1 AS tenant_id,c.ordering_key::jsonb->>2 AS encounter_id,
          (SELECT COUNT(*)::int FROM playground_received r WHERE r.topic=c.topic AND r.group_id=c.group_id AND r.ordering_key=c.ordering_key AND r.applied_at IS NULL) AS buffered
          FROM playground_consumer_streams c WHERE c.topic=$1 AND c.group_id=$2 ORDER BY c.ordering_key LIMIT 100`,
            [this.topic, group.group_id],
          )
        ).rows;
      }
      const controls = (
        await client.query("SELECT * FROM playground_controls WHERE topic=$1", [
          this.topic,
        ])
      ).rows[0];
      const ordering = (
        await client.query(
          `SELECT s.*, (s.published_version::numeric+1)::text AS expected_version,
        (SELECT MIN(m.source_version)::text FROM playground_messages m WHERE m.topic=s.topic AND m.ordering_key=s.ordering_key AND m.sent_at IS NULL) AS next_queued_version
        FROM playground_streams s WHERE s.topic=$1 ORDER BY s.ordering_key LIMIT 100`,
          [this.topic],
        )
      ).rows;
      return {
        ordering,
        topic: this.topic,
        producer_enabled: controls.producer_enabled,
        counts,
        messages,
        groups,
      };
    });
  }

  async close() {
    this.releaseWorkers();
    await this.pool.end();
  }
}
