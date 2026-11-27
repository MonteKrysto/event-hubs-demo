import { readFileSync } from "node:fs";
import {
  Database,
  type DatabaseOptions,
  type Queryable,
} from "../../infrastructure/postgres/database.js";
import { assetUrl } from "../../shared/assets.js";
import { scenario } from "../domain/index.js";
import type {
  AuthEvent,
  AuthHistoryRow,
  Claim,
  Crosswalk,
  Location,
  Receipt,
} from "../models.js";
import { ingest } from "./ingestion.js";
import { inspect, pull } from "./queries.js";
export class History extends Database {
  constructor(options: DatabaseOptions = {}) {
    super({ max: 5, ...options });
  }
  async init(): Promise<this> {
    await this.initialize(
      readFileSync(assetUrl("db/schema.sql"), "utf8"),
      `fiber-init-${this.schema}`,
    );
    return this;
  }
  async recordHeartbeat(name: string, status: string): Promise<void> {
    await this.pool.query(
      "INSERT INTO service_heartbeats(name,status) VALUES($1,$2) ON CONFLICT(name) DO UPDATE SET status=EXCLUDED.status,seen_at=clock_timestamp()",
      [name, status],
    );
  }
  async receipt(
    client: Queryable,
    location: Location,
    eventId: string | null,
    result: string,
  ): Promise<void> {
    await client.query(
      "INSERT INTO receipts(topic,partition_id,kafka_offset,event_id,result) VALUES($1,$2,$3,$4,$5)",
      [location.topic, location.partition, location.offset, eventId, result],
    );
  }
  ingest(raw: Buffer | null, key: Buffer | null, location: Location) {
    return ingest(this, raw, key, location);
  }
  async events(client: Queryable = this.pool): Promise<AuthHistoryRow[]> {
    return (
      await client.query<AuthHistoryRow>(
        "SELECT * FROM events ORDER BY ingest_id",
      )
    ).rows;
  }
  async receiptCursor(): Promise<string> {
    return (
      await this.pool.query<{ cursor: string }>(
        "SELECT COALESCE(MAX(id),0)::text AS cursor FROM receipts",
      )
    ).rows[0].cursor;
  }
  async receiptsAfter(cursor: string): Promise<Receipt[]> {
    return (
      await this.pool.query<Receipt>(
        "SELECT * FROM receipts WHERE id>$1 ORDER BY id",
        [cursor],
      )
    ).rows;
  }
  inspect() {
    return inspect(this);
  }
  async savedScenario(): Promise<AuthEvent[]> {
    await this.pool.query(
      "INSERT INTO demo_scenarios(name,events) VALUES('default',$1) ON CONFLICT DO NOTHING",
      [JSON.stringify(scenario())],
    );
    return (
      await this.pool.query<{ events: AuthEvent[] }>(
        "SELECT events FROM demo_scenarios WHERE name='default'",
      )
    ).rows[0].events;
  }
  pull(crosswalk: Crosswalk[], claims: Claim[]) {
    return pull(this, crosswalk, claims);
  }
}
