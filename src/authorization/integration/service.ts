import type { DemoService } from "../demo/service.js";
import type { History } from "../postgres/history.js";
import type { Queryable } from "../../infrastructure/postgres/database.js";
import type { AuthEvent } from "../models.js";
import type {
  IntegrationState,
  SourcePage,
  RecoveryResult,
  ReceiptResult,
} from "./models.js";

import {
  signature,
  verify,
  queueWebhook,
  replay,
  deliverWebhook,
} from "./webhooks.js";
import { accept, receive } from "./receiver.js";
import { sourcePage, recover } from "./recovery.js";
import { publishOne, pump } from "./publisher.js";
import { tick, start, stop } from "./worker.js";
import { state, activity, controls, snapshot } from "./state.js";
import { randomUUID } from "node:crypto";

// A local vendor simulator and integration receiver. Source delivery, receiver
// acceptance, broker publication, and Kafka ingestion are separate commits.
export class IntegrationDemo {
  readonly history: History;
  readonly pageSize: number;
  readonly webhookSecret: string;
  readonly apiKey: string;
  fetch: typeof globalThis.fetch;
  baseUrl = "";
  running: Promise<void> | null = null;
  timer?: NodeJS.Timeout;

  constructor(
    readonly service: DemoService,
    { pageSize = 20 } = {},
  ) {
    this.service = service;
    this.history = service.history;
    this.pageSize = pageSize;
    this.webhookSecret = process.env.DEMO_WEBHOOK_SECRET || randomUUID();
    this.apiKey = process.env.DEMO_HUMATA_API_KEY || randomUUID();
    this.fetch = (...args) => fetch(...args);
  }

  signature(raw: string | Buffer) {
    return signature(this, raw);
  }

  verify(raw: unknown, supplied: unknown) {
    return verify(this, raw, supplied);
  }

  async state(
    client: Queryable,
    id: string,
    lock = false,
  ): Promise<IntegrationState> {
    return state(client, id, lock);
  }

  activity(
    client: Queryable,
    id: string,
    eventId: string | null,
    kind: string,
    message: string,
  ) {
    return activity(client, id, eventId, kind, message);
  }

  async controls(id: string, input: unknown) {
    return controls(this, id, input);
  }

  async queueWebhook(client: Queryable, id: string, event: AuthEvent) {
    return queueWebhook(this, client, id, event);
  }

  async replay(id: string, eventId: string) {
    return replay(this, id, eventId);
  }

  async deliverWebhook(eventId: string, replay = false) {
    return deliverWebhook(this, eventId, replay);
  }

  // Receiver logic uses the local identity crosswalk, not Humata's source tables.
  async accept(
    client: Queryable,
    event: unknown,
    via: "webhook" | "api",
  ): Promise<ReceiptResult> {
    return accept(this, client, event, via);
  }

  receive(event: unknown): Promise<ReceiptResult> {
    return receive(this, event);
  }

  // Simulated vendor endpoint: a stable, per-encounter revision cursor. Source
  // revisions are allocated under the encounter row lock, so commit order cannot
  // jump over an earlier uncommitted revision as a global BIGSERIAL cursor could.
  async sourcePage(
    id: string,
    after: string = "0",
    through?: string,
  ): Promise<SourcePage> {
    return sourcePage(this, id, after, through);
  }

  async recover(id: string): Promise<RecoveryResult> {
    return recover(this, id);
  }

  async publishOne() {
    return publishOne(this);
  }

  async pump(limit = 10) {
    return pump(this, limit);
  }

  async tick(): Promise<void> {
    return tick(this);
  }

  start(baseUrl: string, { automatic = true } = {}) {
    return start(this, baseUrl, { automatic });
  }

  async stop() {
    return stop(this);
  }

  async snapshot(client: Queryable, id: string) {
    return snapshot(this, client, id);
  }
}
