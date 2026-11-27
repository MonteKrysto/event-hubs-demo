import type pg from "pg";
import { readFileSync } from "node:fs";
import {
  Database,
  type DatabaseOptions,
} from "../../infrastructure/postgres/database.js";
import { assetUrl } from "../../shared/assets.js";
import { demoRequest } from "../../messaging/demo-request.js";
import type {
  Acceptance,
  BrokerAck,
  GroupRow,
  IncomingRecord,
  IntakeSnapshot,
  MessagePayload,
  MessageRow,
} from "../../messaging/contracts.js";
import { accept } from "./accept-events.js";
import { next, attempt, sent, failed } from "./publisher.js";
import { receive } from "./inbox.js";
import { snapshot } from "./snapshot.js";
import { controls, setProducer, groups, setGroup } from "./controls.js";
export const MESSAGE_TOPIC = process.env.PLAYGROUND_TOPIC || "demo-messages";
export class MessageStore extends Database {
  readonly topic: string;
  private workerLock: pg.PoolClient | null = null;
  constructor({
    topic = MESSAGE_TOPIC,
    ...options
  }: DatabaseOptions & { topic?: string } = {}) {
    super(options);
    this.topic = topic;
  }
  async init(): Promise<this> {
    await this.initialize(
      readFileSync(assetUrl("db/playground.sql"), "utf8"),
      `playground-init-${this.schema}`,
    );
    await this.transaction(async (client) => {
      await client.query(
        "INSERT INTO playground_controls(topic) VALUES($1) ON CONFLICT DO NOTHING",
        [this.topic],
      );
      for (const [suffix, label] of [
        ["a", "Group A"],
        ["b", "Group B"],
      ])
        await client.query(
          "INSERT INTO playground_groups(topic,group_id,label) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
          [this.topic, `fiber-${this.topic}-${suffix}`, label],
        );
    });
    return this;
  }
  async claimWorkers(): Promise<void> {
    const client = await this.pool.connect();
    try {
      const { rows } = await client.query<{ locked: boolean }>(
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
  releaseWorkers(): void {
    this.workerLock?.release(true);
    this.workerLock = null;
  }
  async enqueue(count: number): Promise<{ saved: number }> {
    const result = await this.accept(demoRequest(count));
    return { saved: result.accepted };
  }
  accept(
    input: unknown,
    options?: { allowLegacy?: boolean },
  ): Promise<Acceptance> {
    return accept(this, input, options);
  }
  payload(row: MessageRow): MessagePayload {
    return {
      id: row.event_id,
      number: row.sequence,
      text: row.body,
      created_at: new Date(row.created_at).toISOString(),
      ...(row.ordering_key
        ? {
            application_id: row.application_id,
            tenant_id: row.tenant_id!,
            encounter_id: row.encounter_id!,
            version: row.source_version!,
          }
        : {}),
    };
  }
  key(row: MessageRow): string {
    return row.ordering_key || String(BigInt(row.sequence) % 2n);
  }
  controls(): Promise<{ producer_enabled: boolean }> {
    return controls(this);
  }
  setProducer(enabled: boolean): Promise<void> {
    return setProducer(this, enabled);
  }
  groups(): Promise<GroupRow[]> {
    return groups(this);
  }
  setGroup(id: string, enabled: boolean): Promise<void> {
    return setGroup(this, id, enabled);
  }
  next(): Promise<MessageRow | null> {
    return next(this);
  }
  attempt(id: string): Promise<void> {
    return attempt(this, id);
  }
  sent(id: string, ack: BrokerAck): Promise<void> {
    return sent(this, id, ack);
  }
  failed(id: string, error: unknown): Promise<void> {
    return failed(this, id, error);
  }
  async health(): Promise<void> {
    await this.pool.query("SELECT 1");
  }
  async resetRetries(): Promise<void> {
    await this.pool.query(
      "UPDATE playground_messages SET next_attempt_at=clock_timestamp() WHERE topic=$1 AND sent_at IS NULL",
      [this.topic],
    );
  }
  receive(id: string, input: IncomingRecord): Promise<void> {
    return receive(this, id, input);
  }
  snapshot(): Promise<IntakeSnapshot> {
    return snapshot(this);
  }
  override async close(): Promise<void> {
    this.releaseWorkers();
    await super.close();
  }
}
