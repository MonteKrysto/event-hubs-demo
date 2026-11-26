import pg from "pg";
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { demoRequest } from "./intake-client.js";
import { encounter, orderingKey } from "./message-ordering.js";

const sql = readFileSync(
  new URL("../db/app-outbox.sql", import.meta.url),
  "utf8",
);

export class AppStore {
  constructor({
    connectionString = process.env.APP_DATABASE_URL,
    schema = "public",
    applicationId = process.env.APPLICATION_ID || "demo-producer",
  } = {}) {
    if (!connectionString)
      throw new Error(
        "Set APP_DATABASE_URL for the producer application database.",
      );
    if (!/^[a-z_][a-z0-9_]*$/.test(schema))
      throw new Error("Invalid application schema.");
    if (!/^[a-z][a-z0-9._-]{0,63}$/.test(applicationId))
      throw new Error("Invalid application ID.");
    this.schema = schema;
    this.applicationId = applicationId;
    this.pool = new pg.Pool({
      connectionString,
      options: `-c search_path=${schema}`,
      max: 6,
      connectionTimeoutMillis: 5000,
    });
    this.pool.on("error", (error) =>
      console.error("Application database:", error.message),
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
        `app-outbox-init:${this.schema}`,
      ]);
      await client.query(`CREATE SCHEMA IF NOT EXISTS "${this.schema}"`);
      await client.query(sql);
      await client.query(
        "INSERT INTO app_settings(application_id) VALUES($1) ON CONFLICT DO NOTHING",
        [this.applicationId],
      );
    });
    return this;
  }
  async claimSender() {
    const client = await this.pool.connect();
    try {
      const { rows } = await client.query(
        "SELECT pg_try_advisory_lock(hashtext($1)) AS locked",
        [`app-sender:${this.schema}:${this.applicationId}`],
      );
      if (!rows[0].locked)
        throw new Error("Another sender already owns this application outbox.");
      this.senderLock = client;
    } catch (error) {
      client.release();
      throw error;
    }
  }
  releaseSender() {
    if (this.senderLock) {
      this.senderLock.release(true);
      this.senderLock = null;
    }
  }
  async enqueue(count, requestId = randomUUID(), identity) {
    if (
      typeof requestId !== "string" ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(
        requestId,
      )
    )
      throw Object.assign(new Error("Provide a UUID request_id."), {
        status: 400,
      });
    const target = encounter(identity);
    const key = orderingKey(this.applicationId, target);
    const payload = {
      ...demoRequest(count),
      application_id: this.applicationId,
      request_id: requestId.toLowerCase(),
    };
    return this.transaction(async (client) => {
      // Lock the command before allocating versions: an uncertain retry must not consume new versions.
      await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [
        `app-command:${this.schema}:${payload.request_id}`,
      ]);
      const existing = (
        await client.query("SELECT * FROM app_outbox WHERE request_id=$1", [
          payload.request_id,
        ])
      ).rows[0];
      if (existing) {
        if (
          existing.application_id !== this.applicationId ||
          existing.message_count !== count ||
          existing.ordering_key !== key
        )
          throw Object.assign(
            new Error(
              "This request ID was already used for a different local save.",
            ),
            { status: 409 },
          );
        return {
          saved: count,
          request_id: payload.request_id,
          duplicate: true,
          first_version: existing.first_version,
          last_version: existing.last_version,
        };
      }
      await client.query(
        "INSERT INTO app_streams(application_id,tenant_id,encounter_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
        [this.applicationId, target.tenant_id, target.encounter_id],
      );
      // UPDATE holds a per-encounter row lock until the whole business/outbox transaction commits.
      const { last_version } = (
        await client.query(
          "UPDATE app_streams SET last_version=last_version+$4 WHERE application_id=$1 AND tenant_id=$2 AND encounter_id=$3 RETURNING last_version",
          [this.applicationId, target.tenant_id, target.encounter_id, count],
        )
      ).rows[0];
      const first = BigInt(last_version) - BigInt(count) + 1n;
      payload.messages = payload.messages.map((message, index) => ({
        ...message,
        ...target,
        version: String(first + BigInt(index)),
        text: `Update ${first + BigInt(index)} for ${target.encounter_id}`,
      }));
      await client.query(
        "INSERT INTO app_outbox(request_id,application_id,payload,message_count,ordering_key,first_version,last_version) VALUES($1,$2,$3,$4,$5,$6,$7)",
        [
          payload.request_id,
          this.applicationId,
          payload,
          count,
          key,
          String(first),
          last_version,
        ],
      );
      for (const message of payload.messages)
        await client.query(
          "INSERT INTO app_messages(event_id,application_id,body,request_id,tenant_id,encounter_id,source_version) VALUES($1,$2,$3,$4,$5,$6,$7)",
          [
            message.id,
            this.applicationId,
            message.text,
            payload.request_id,
            target.tenant_id,
            target.encounter_id,
            message.version,
          ],
        );
      return {
        saved: count,
        request_id: payload.request_id,
        duplicate: false,
        first_version: String(first),
        last_version,
      };
    });
  }
  async enabled() {
    return (
      await this.pool.query(
        "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
        [this.applicationId],
      )
    ).rows[0].sender_enabled;
  }
  async setEnabled(enabled) {
    if (typeof enabled !== "boolean")
      throw Object.assign(new Error("enabled must be true or false."), {
        status: 400,
      });
    await this.pool.query(
      "UPDATE app_settings SET sender_enabled=$2 WHERE application_id=$1",
      [this.applicationId, enabled],
    );
    if (enabled)
      await this.pool.query(
        "UPDATE app_outbox SET next_attempt_at=clock_timestamp() WHERE application_id=$1 AND handed_off_at IS NULL",
        [this.applicationId],
      );
  }
  async next() {
    const { rows } = await this.pool.query(
      `SELECT o.* FROM app_outbox o WHERE o.application_id=$1 AND o.handed_off_at IS NULL AND o.next_attempt_at <= clock_timestamp()
      AND NOT EXISTS(SELECT 1 FROM app_outbox earlier WHERE earlier.application_id=o.application_id AND earlier.handed_off_at IS NULL
        AND earlier.ordering_key IS NOT DISTINCT FROM o.ordering_key
        AND (CASE WHEN o.ordering_key IS NULL THEN (earlier.created_at,earlier.request_id)<(o.created_at,o.request_id) ELSE earlier.first_version<o.first_version END))
      ORDER BY o.created_at,o.request_id LIMIT 1`,
      [this.applicationId],
    );
    return rows[0] || null;
  }
  async attempt(id) {
    await this.pool.query(
      "UPDATE app_outbox SET attempts=attempts+1 WHERE request_id=$1 AND application_id=$2",
      [id, this.applicationId],
    );
  }
  async handedOff(id) {
    await this.pool.query(
      "UPDATE app_outbox SET handed_off_at=clock_timestamp(),last_error=NULL WHERE request_id=$1 AND application_id=$2",
      [id, this.applicationId],
    );
  }
  async failed(id, error) {
    await this.pool.query(
      "UPDATE app_outbox SET last_error=$3,next_attempt_at=clock_timestamp()+LEAST(15,POWER(2,LEAST(attempts,4))) * interval '1 second' WHERE request_id=$1 AND application_id=$2",
      [id, this.applicationId, error.message],
    );
  }
  async snapshot() {
    return this.transaction(async (client) => {
      await client.query(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
      );
      const counts = (
        await client.query(
          "SELECT COUNT(*)::int AS created,COUNT(*) FILTER(WHERE o.handed_off_at IS NULL)::int AS pending,COUNT(o.handed_off_at)::int AS handed_off FROM app_messages m JOIN app_outbox o USING(request_id) WHERE m.application_id=$1",
          [this.applicationId],
        )
      ).rows[0];
      const messages = (
        await client.query(
          "SELECT m.*,o.handed_off_at,o.attempts,o.last_error FROM app_messages m JOIN app_outbox o USING(request_id) WHERE m.application_id=$1 ORDER BY m.sequence DESC LIMIT 100",
          [this.applicationId],
        )
      ).rows;
      const enabled = (
        await client.query(
          "SELECT sender_enabled FROM app_settings WHERE application_id=$1",
          [this.applicationId],
        )
      ).rows[0].sender_enabled;
      const streams = (
        await client.query(
          "SELECT tenant_id,encounter_id,last_version FROM app_streams WHERE application_id=$1 ORDER BY tenant_id,encounter_id",
          [this.applicationId],
        )
      ).rows;
      return {
        application_id: this.applicationId,
        enabled,
        counts,
        messages,
        streams,
      };
    });
  }
  async close() {
    this.releaseSender();
    await this.pool.end();
  }
}

export class AppSender {
  constructor(store, intake) {
    this.store = store;
    this.intake = intake;
    this.status = { status: "starting", error: null };
    this.stopping = false;
    this.controls = Promise.resolve();
  }
  async start() {
    await this.store.claimSender();
    this.timer = setInterval(
      () =>
        this.pump().catch((error) =>
          console.error("Application sender:", error.message),
        ),
      300,
    );
    this.timer.unref();
    this.pump().catch((error) =>
      console.error("Application sender:", error.message),
    );
  }
  pump() {
    if (this.stopping) return Promise.resolve();
    this.running ??= this.deliver().finally(() => {
      this.running = null;
    });
    return this.running;
  }
  async deliver() {
    if (!(await this.store.enabled())) {
      this.status = { status: "off", error: null };
      return;
    }
    for (let n = 0; n < 5 && !this.stopping; n++) {
      if (!(await this.store.enabled())) return;
      const row = await this.store.next();
      if (!row) {
        if (this.status.status !== "error")
          this.status = { status: "ready", error: null };
        return;
      }
      await this.store.attempt(row.request_id);
      try {
        this.status = { status: "sending", error: null };
        const ack = await (row.ordering_key
          ? this.intake.submit(row.payload)
          : this.intake.submitLegacy(row.payload));
        if (
          ack.status !== "accepted" ||
          ack.request_id !== row.request_id ||
          ack.accepted !== row.message_count
        )
          throw new Error("Central intake did not confirm the saved batch.");
        await this.store.handedOff(row.request_id);
        this.status = { status: "ready", error: null };
      } catch (error) {
        this.status = { status: "error", error: error.message };
        console.error(
          "Application handoff failed; local outbox retained:",
          error.message,
        );
        await this.store.failed(row.request_id, error);
        // Backoff blocks later batches of this encounter, while other encounters remain eligible.
        continue;
      }
    }
  }
  setEnabled(enabled) {
    const action = this.controls.then(async () => {
      await this.store.setEnabled(enabled);
      await this.running;
      this.status = { status: enabled ? "ready" : "off", error: null };
    });
    this.controls = action.catch(() => {});
    return action;
  }
  async stop() {
    this.stopping = true;
    clearInterval(this.timer);
    await this.controls;
    await this.running;
    this.store.releaseSender();
  }
}
