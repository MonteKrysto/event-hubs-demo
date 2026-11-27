import type { History } from "../postgres/history.js";
import type { Publisher } from "../models.js";
import type { IntegrationDemo } from "../integration/service.js";
import type { Queryable } from "../../infrastructure/postgres/database.js";
import type {
  AuthEvent,
  AuthInput,
  ScenarioRow,
  ScenarioProfile,
  AuthHistoryRow,
  PullRow,
  ReviewRow,
  EventDelivery,
  SampleSeedResult,
} from "../models.js";

import {
  createScenario,
  activeScenario,
  startScenario,
  selectScenario,
  getScenario,
} from "./scenarios.js";
import { addSamples, seedSamples } from "./seed-samples.js";
import { send, retry, deliver } from "./publications.js";
import { pull, review, historyRows } from "./reviews.js";
import { evidence } from "./resolve-evidence.js";
import { snapshot } from "./snapshot.js";

export { DemoError } from "./error.js";

export class DemoService {
  integration?: IntegrationDemo;
  loadingSamples: Promise<SampleSeedResult> | null = null;
  constructor(
    readonly history: History,
    readonly publisher: Publisher,
  ) {
    this.history = history;
    this.publisher = publisher;
  }

  async createScenario(
    client: Queryable,
    profile: ScenarioProfile = {},
    activate = true,
  ): Promise<ScenarioRow> {
    return createScenario(client, profile, activate);
  }

  async activeScenario(): Promise<ScenarioRow> {
    return activeScenario(this);
  }

  async startScenario(): Promise<ScenarioRow> {
    return startScenario(this);
  }

  async selectScenario(id: string): Promise<ScenarioRow> {
    return selectScenario(this, id);
  }

  async addSamples(): Promise<SampleSeedResult> {
    return addSamples(this);
  }

  async seedSamples(): Promise<SampleSeedResult> {
    return seedSamples(this);
  }

  async getScenario(
    client: Queryable,
    id: string,
    lock = false,
  ): Promise<ScenarioRow> {
    return getScenario(client, id, lock);
  }

  async send(
    id: string,
    input: AuthInput,
    { occurredAt }: { occurredAt?: string } = {},
  ): Promise<EventDelivery> {
    return send(this, id, input, { occurredAt });
  }

  async retry(id: string, eventId: string): Promise<unknown> {
    return retry(this, id, eventId);
  }

  async deliver(event: AuthEvent): Promise<EventDelivery> {
    return deliver(this, event);
  }

  async pull(id: string): Promise<PullRow> {
    return pull(this, id);
  }

  async review(id: string): Promise<ReviewRow> {
    return review(this, id);
  }

  async historyRows(
    client: Queryable,
    current: ScenarioRow,
  ): Promise<AuthHistoryRow[]> {
    return historyRows(client, current);
  }

  async evidence(id: string, eventId: string) {
    return evidence(this, id, eventId);
  }

  async snapshot() {
    return snapshot(this);
  }
}
