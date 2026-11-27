import express, { type ErrorRequestHandler } from "express";
import type { MessageRuntime } from "../../delivery/runtime.js";
import type { AcceptanceRepository } from "../ports.js";
import { intakeKey } from "../../infrastructure/http/security.js";
import {
  bodyRecord,
  booleanInput,
  pathParam,
} from "../../infrastructure/http/input.js";
import { isRecord } from "../../messaging/ordering.js";
import { errorMessage, errorStatus } from "../../shared/errors.js";
type RuntimeControl = Pick<
  MessageRuntime,
  "snapshot" | "setProducer" | "setGroup"
>;
export function createIntakeApp(
  { runtime, store }: { runtime: RuntimeControl; store: AcceptanceRepository },
  { apiKey = process.env.INTAKE_API_KEY } = {},
) {
  if (!apiKey)
    throw new Error("Set INTAKE_API_KEY before starting centralized intake.");
  const app = express();
  app.disable("x-powered-by");
  app.use(intakeKey(apiKey));
  app.use(express.json({ limit: "256kb" }));
  app.get("/health", async (_req, res) => {
    await store.health();
    res.json({ status: "ready", storage: "centralized-postgresql" });
  });
  app.post("/v1/events", async (req, res) =>
    res.status(202).json(await store.accept(req.body)),
  );
  app.post("/v1/legacy-events", async (req, res) => {
    const input: unknown = req.body;
    if (
      isRecord(input) &&
      Array.isArray(input.messages) &&
      input.messages.some(
        (message: unknown) =>
          isRecord(message) &&
          ["tenant_id", "encounter_id", "version"].some(
            (field) => message[field] !== undefined,
          ),
      )
    ) {
      res.status(400).json({ error: "Use /v1/events for ordered messages." });
      return;
    }
    res.status(202).json(await store.accept(input, { allowLegacy: true }));
  });
  app.get("/api/state", async (_req, res) =>
    res.json({
      ...(await runtime.snapshot()),
      storage: { mode: "centralized", owner: "event-intake" },
    }),
  );
  app.post("/api/producer", async (req, res) => {
    await runtime.setProducer(booleanInput(bodyRecord(req.body).enabled));
    res.json({ ok: true });
  });
  app.post("/api/groups/:id", async (req, res) => {
    await runtime.setGroup(
      pathParam(req, "id"),
      booleanInput(bodyRecord(req.body).enabled),
    );
    res.json({ ok: true });
  });
  app.use((_req, res) =>
    res.status(404).json({ error: "Unknown intake endpoint." }),
  );
  const errors: ErrorRequestHandler = (error: unknown, _req, res, _next) => {
    const status = errorStatus(error) || 503;
    if (status >= 500) console.error("Central intake:", error);
    res.status(status).json({
      error:
        status < 500
          ? errorMessage(error)
          : "Central storage could not confirm acceptance. Retry the same request and message IDs.",
    });
  };
  app.use(errors);
  return app;
}
