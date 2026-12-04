import type pg from "pg";
import { readFileSync } from "node:fs";
import {
  Database,
  type DatabaseOptions,
} from "../../infrastructure/postgres/database.js";
import { assetUrl } from "../../shared/assets.js";
import { MESSAGE_TOPIC } from "../../shared/topic.js";
import type { GroupRow, IncomingRecord } from "../../messaging/contracts.js";
import type { ConsumerRepository } from "../../delivery/ports.js";
import { AppError } from "../../shared/errors.js";
import { receive } from "./inbox.js";

export class ConsumerStore extends Database implements ConsumerRepository {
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
      readFileSync(assetUrl("db/consumer.sql"), "utf8"),
      `consumer-init-${this.schema}`,
    );
    for (const [suffix, label] of [
      ["a", "Group A"],
      ["b", "Group B"],
    ])
      await this.pool.query(
        "INSERT INTO consumer_groups(topic,group_id,label) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
        [this.topic, `fiber-${this.topic}-${suffix}`, label],
      );
    return this;
  }
  async claimWorkers(): Promise<void> {
    const client = await this.pool.connect();
    try {
      const result = await client.query<{ locked: boolean }>(
        "SELECT pg_try_advisory_lock(hashtext($1)) AS locked",
        [`consumer-workers-${this.schema}-${this.topic}`],
      );
      if (!result.rows[0].locked)
        throw new Error(
          "Another consumer runtime already owns this database and topic.",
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
  async groups(): Promise<GroupRow[]> {
    return (
      await this.pool.query<GroupRow>(
        "SELECT * FROM consumer_groups WHERE topic=$1 ORDER BY group_id",
        [this.topic],
      )
    ).rows;
  }
  async setGroup(id: string, enabled: boolean): Promise<void> {
    if (typeof enabled !== "boolean")
      throw new AppError("enabled must be true or false.");
    const result = await this.pool.query(
      "UPDATE consumer_groups SET enabled=$3 WHERE topic=$1 AND group_id=$2",
      [this.topic, id, enabled],
    );
    if (!result.rowCount) throw new AppError("Unknown consumer group.", 404);
  }
  receive(groupId: string, record: IncomingRecord): Promise<void> {
    return receive(this, groupId, record);
  }
  override async close(): Promise<void> {
    this.releaseWorkers();
    await super.close();
  }
}
