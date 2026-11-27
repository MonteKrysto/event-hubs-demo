import express, { type ErrorRequestHandler } from "express";
import type { IncomingMessage } from "node:http";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { assetPath } from "../../shared/assets.js";
import { errorMessage, errorProperty } from "../../shared/errors.js";
import { localApi } from "../../infrastructure/http/security.js";
import { SnapshotFeed } from "../../infrastructure/http/snapshot-feed.js";
import { BrokerHealth } from "../../infrastructure/kafka/health.js";
import type { DemoService } from "../demo/service.js";
import { DemoError } from "../demo/error.js";
import { IntegrationDemo } from "../integration/service.js";
import { registerRoutes } from "./routes.js";
export function createWebApp(
  service: DemoService,
  integrationOptions: { pageSize?: number } = {},
) {
  const app = express(),
    instanceId = randomUUID(),
    rawBodies = new WeakMap<IncomingMessage, Buffer>();
  const integration = new IntegrationDemo(service, integrationOptions),
    broker = new BrokerHealth();
  const feed = new SnapshotFeed(
    async () => ({
      ...(await service.snapshot()),
      broker: broker.state,
      database: { status: "connected" },
    }),
    (value, revision) => ({ ...value, revision, instance_id: instanceId }),
    1000,
    "The event history is unavailable. Check PostgreSQL and try again.",
  );
  app.disable("x-powered-by");
  app.use("/api", localApi);
  app.use(
    express.json({
      limit: "16kb",
      verify: (req, _res, raw) => {
        rawBodies.set(req, raw);
      },
    }),
  );
  registerRoutes(app, service, integration, rawBodies, () => feed.read());
  app.get("/api/state", async (_req, res) => res.json(await feed.read()));
  app.get("/api/stream", async (req, res) => feed.connect(req, res));
  app.get("/api/evidence", (_req, res) =>
    res.json({
      content: readFileSync(assetPath("fixtures/evidence.txt"), "utf8"),
    }),
  );
  app.use("/api", (_req, res) =>
    res.status(404).json({ error: "Unknown demo action." }),
  );
  app.use(express.static(assetPath("dist/web")));
  app.get(["/", "/humata", "/flow"], (_req, res) =>
    res.sendFile(assetPath("dist/web/index.html")),
  );
  const errors: ErrorRequestHandler = (error: unknown, _req, res, _next) => {
    const status =
      error instanceof DemoError
        ? error.status
        : errorProperty(error, "type") === "entity.parse.failed"
          ? 400
          : 503;
    if (status >= 500 && !errorProperty(error, "simulated"))
      console.error(`Web demo: ${errorMessage(error)}`);
    const message =
      error instanceof DemoError
        ? error.message
        : status === 400
          ? "The request contains invalid JSON."
          : "The demo could not complete this request. Check the service logs and try again.";
    if (!res.headersSent) res.status(status).json({ error: message });
  };
  app.use(errors);
  return {
    app,
    integration,
    startWorkers: (baseUrl: string, options: { automatic?: boolean } = {}) =>
      integration.start(baseUrl, options),
    checkBroker: () => broker.check(),
    close: () => {
      feed.close();
      broker.close();
      return integration.stop();
    },
  };
}
