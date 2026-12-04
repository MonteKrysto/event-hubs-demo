import type pg from "pg";
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import {
  Database,
  type DatabaseOptions,
} from "../../infrastructure/postgres/database.js";
import { assetUrl } from "../../shared/assets.js";
import type { Encounter } from "../../messaging/contracts.js";
import type { SaveResult, ApplicationRepository } from "../ports.js";
import { enqueue } from "./save-messages.js";
import { enabled, setEnabled } from "./controls.js";
import { MESSAGE_TOPIC } from "../../shared/topic.js";
import type { BrokerAck } from "../../messaging/contracts.js";
import {
  nextPublication,
  publicationAttempt,
  published,
  publicationFailed,
  resetPublicationRetries,
} from "./publication.js";
import { publicationSnapshot } from "./publication-snapshot.js";

export class AppStore extends Database implements ApplicationRepository {
  readonly applicationId: string;
  readonly topic: string;
  private senderLock: pg.PoolClient | null = null;
  constructor({
    connectionString = process.env.APP_DATABASE_URL,
    applicationId = process.env.APPLICATION_ID || "demo-producer",
    schema = "public",
    topic = MESSAGE_TOPIC,
    ...options
  }: DatabaseOptions & { applicationId?: string; topic?: string } = {}) {
    if (!connectionString)
      throw new Error(
        "Set APP_DATABASE_URL for the producer application database.",
      );
    if (!/^[a-z][a-z0-9._-]{0,63}$/.test(applicationId))
      throw new Error("Invalid application ID.");
    super({ max: 6, ...options, schema, connectionString });
    this.applicationId = applicationId;
    this.topic = topic;
  }
  async init(): Promise<this> {
    await this.initialize(
      readFileSync(assetUrl("db/app-outbox.sql"), "utf8"),
      `app-outbox-init:${this.schema}`,
    );
    await this.pool.query(
      "INSERT INTO app_settings(application_id) VALUES($1) ON CONFLICT DO NOTHING",
      [this.applicationId],
    );
    return this;
  }
  async claimSender(): Promise<void> {
    const client = await this.pool.connect();
    try {
      const { rows } = await client.query<{ locked: boolean }>(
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
  releaseSender(): void {
    this.senderLock?.release(true);
    this.senderLock = null;
  }
  enqueue(
    count: number,
    requestId: string = randomUUID(),
    identity?: Encounter,
  ): Promise<SaveResult> {
    return enqueue(this, count, requestId, identity);
  }
  enabled(): Promise<boolean> {
    return enabled(this);
  }
  setEnabled(value: boolean): Promise<void> {
    return setEnabled(this, value);
  }
  nextPublication() {
    return nextPublication(this);
  }
  publicationAttempt(id: string) {
    return publicationAttempt(this, id);
  }
  published(id: string, ack: BrokerAck) {
    return published(this, id, ack);
  }
  publicationFailed(id: string, error: unknown) {
    return publicationFailed(this, id, error);
  }
  resetPublicationRetries() {
    return resetPublicationRetries(this);
  }
  publicationSnapshot() {
    return publicationSnapshot(this);
  }
  override async close(): Promise<void> {
    this.releaseSender();
    await super.close();
  }
}
