import type { Express, Request, RequestHandler } from "express";
import type { IncomingMessage } from "node:http";
import type { DemoService } from "../demo/service.js";
import type { IntegrationDemo } from "../integration/service.js";
import { DemoError } from "../demo/error.js";
import {
  bodyRecord,
  optionalString,
  pathParam,
} from "../../infrastructure/http/input.js";
import type { AuthInput } from "../models.js";
function authorizationInput(value: unknown): AuthInput {
  const input = bodyRecord(value);
  return {
    status: typeof input.status === "string" ? input.status : "",
    authorization_number: input.authorization_number,
    valid_from: optionalString(input.valid_from),
    valid_to: optionalString(input.valid_to),
  };
}
export function registerRoutes(
  app: Express,
  service: DemoService,
  integration: IntegrationDemo,
  rawBodies: WeakMap<IncomingMessage, Buffer>,
  refresh: () => Promise<unknown>,
): void {
  app.post("/api/integration/webhook", async (req, res) => {
    if (!integration.verify(rawBodies.get(req), req.get("x-demo-signature")))
      throw new DemoError("The webhook signature is invalid.", 401);
    res.json(await integration.receive(req.body));
  });
  app.get("/api/humata/scenarios/:id/changes", async (req, res) => {
    if (req.get("x-demo-api-key") !== integration.apiKey)
      throw new DemoError("The Humata API key is invalid.", 401);
    res.json(
      await integration.sourcePage(
        pathParam(req, "id"),
        optionalString(req.query.after),
        optionalString(req.query.through),
      ),
    );
  });
  const action =
    (work: (req: Request) => Promise<unknown>): RequestHandler =>
    async (req, res) => {
      const result = await work(req);
      await refresh();
      res.json({ result });
    };
  app.post(
    "/api/scenarios/:id/delivery-controls",
    action((req) => integration.controls(pathParam(req, "id"), req.body || {})),
  );
  app.post(
    "/api/scenarios/:id/recover",
    action((req) => integration.recover(pathParam(req, "id"))),
  );
  app.post(
    "/api/scenarios",
    action(() => service.startScenario()),
  );
  app.post(
    "/api/samples",
    action(() => service.addSamples()),
  );
  app.post(
    "/api/scenarios/:id/select",
    action((req) => service.selectScenario(pathParam(req, "id"))),
  );
  app.post(
    "/api/scenarios/:id/events",
    action((req) =>
      service.send(pathParam(req, "id"), authorizationInput(req.body || {})),
    ),
  );
  app.post(
    "/api/scenarios/:id/events/:eventId/retry",
    action((req) =>
      service.retry(pathParam(req, "id"), pathParam(req, "eventId")),
    ),
  );
  app.post(
    "/api/scenarios/:id/pull",
    action((req) => service.pull(pathParam(req, "id"))),
  );
  app.post(
    "/api/scenarios/:id/review",
    action((req) => service.review(pathParam(req, "id"))),
  );
  app.get("/api/scenarios/:id/events/:eventId/evidence", async (req, res) =>
    res.json(
      await service.evidence(pathParam(req, "id"), pathParam(req, "eventId")),
    ),
  );
}
