import express, { type ErrorRequestHandler } from "express";
import type { ConsumerMonitor } from "../ports.js";
import { requireApiKey } from "../../infrastructure/http/security.js";
import {
  booleanInput,
  bodyRecord,
  pathParam,
} from "../../infrastructure/http/input.js";
import { errorMessage, errorStatus } from "../../shared/errors.js";

// Demo observation and pause controls only. There is deliberately no event-ingestion route.
export function createConsumerApp(runtime: ConsumerMonitor, apiKey: string) {
  const app = express();
  app.disable("x-powered-by");
  app.use(requireApiKey(apiKey));
  app.use(express.json({ limit: "4kb" }));
  app.get("/api/state", async (_req, res) =>
    res.json(await runtime.snapshot()),
  );
  app.post("/api/groups/:id", async (req, res) => {
    await runtime.setGroup(
      pathParam(req, "id"),
      booleanInput(bodyRecord(req.body).enabled),
    );
    res.json({ ok: true });
  });
  app.use((_req, res) =>
    res.status(404).json({ error: "Unknown consumer endpoint." }),
  );
  const errors: ErrorRequestHandler = (error: unknown, _req, res, _next) => {
    const status = errorStatus(error) || 503;
    if (status >= 500) console.error("Consumer API:", errorMessage(error));
    res.status(status).json({
      error:
        status < 500 ? errorMessage(error) : "Consumer storage is unavailable.",
    });
  };
  app.use(errors);
  return app;
}
