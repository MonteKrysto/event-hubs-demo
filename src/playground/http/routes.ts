import type { Express } from "express";
import type { ProducerRepository } from "../../producer/publication-ports.js";
import type { PlaygroundDependencies } from "../snapshot.js";
import { encounter } from "../../messaging/ordering.js";
import {
  bodyRecord,
  booleanInput,
  countInput,
  optionalString,
  pathParam,
} from "../../infrastructure/http/input.js";

export function registerRoutes(
  app: Express,
  {
    store,
    sender,
    consumers,
  }: PlaygroundDependencies & { store: ProducerRepository },
  refresh: () => Promise<unknown>,
): void {
  app.post("/api/messages", async (req, res) => {
    const body = bodyRecord(req.body);
    const result = await store.enqueue(
      countInput(body.count),
      optionalString(body.request_id),
      body.encounter === undefined ? undefined : encounter(body.encounter),
    );
    res.status(201).json(result);
    refresh().catch(() => {});
  });
  app.post("/api/producer", async (req, res) => {
    await sender.setEnabled(booleanInput(bodyRecord(req.body).enabled));
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.post("/api/groups/:id", async (req, res) => {
    await consumers.setGroup(
      pathParam(req, "id"),
      booleanInput(bodyRecord(req.body).enabled),
    );
    res.json({ ok: true });
    refresh().catch(() => {});
  });
}
