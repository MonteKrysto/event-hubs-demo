import type { Express } from "express";
import type { IntakePort } from "../../producer/ports.js";
import type { PlaygroundOptions } from "../snapshot.js";
import { demoRequest } from "../../messaging/demo-request.js";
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
  intake: IntakePort,
  { localStore, sender }: PlaygroundOptions,
  refresh: () => Promise<unknown>,
): void {
  app.post("/api/messages", async (req, res) => {
    const body = bodyRecord(req.body),
      count = countInput(body.count);
    if (localStore) {
      const result = await localStore.enqueue(
        count,
        optionalString(body.request_id),
        body.encounter === undefined ? undefined : encounter(body.encounter),
      );
      res.status(201).json(result);
    } else {
      const result = await intake.submit(demoRequest(count));
      res
        .status(201)
        .json({ saved: result.accepted, request_id: result.request_id });
    }
    refresh().catch(() => {});
  });
  app.post("/api/producer", async (req, res) => {
    const enabled = booleanInput(bodyRecord(req.body).enabled);
    if (sender) await sender.setEnabled(enabled);
    else await intake.setProducer(enabled);
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.post("/api/central-producer", async (req, res) => {
    await intake.setProducer(booleanInput(bodyRecord(req.body).enabled));
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.post("/api/groups/:id", async (req, res) => {
    await intake.setGroup(
      pathParam(req, "id"),
      booleanInput(bodyRecord(req.body).enabled),
    );
    res.json({ ok: true });
    refresh().catch(() => {});
  });
}
