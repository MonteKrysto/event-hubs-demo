import express from "express";
import { timingSafeEqual } from "node:crypto";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { MessageStore } from "./playground-store.js";
import { MessageRuntime } from "./playground-runtime.js";

export function createIntakeApp(
  runtime,
  { apiKey = process.env.INTAKE_API_KEY } = {},
) {
  if (!apiKey)
    throw new Error("Set INTAKE_API_KEY before starting centralized intake.");
  const app = express();
  app.disable("x-powered-by");
  app.use((req, res, next) => {
    res.set("Cache-Control", "no-store");
    const actual = Buffer.from(req.get("x-intake-api-key") || "");
    const expected = Buffer.from(apiKey);
    if (actual.length !== expected.length || !timingSafeEqual(actual, expected))
      return res
        .status(401)
        .json({ error: "A valid intake API key is required." });
    if (req.method === "POST" && !req.is("application/json"))
      return res.status(415).json({ error: "Send JSON for this action." });
    next();
  });
  app.use(express.json({ limit: "256kb" }));
  app.get("/health", async (_req, res) => {
    await runtime.store.pool.query("SELECT 1");
    res.json({ status: "ready", storage: "centralized-postgresql" });
  });
  app.post("/v1/events", async (req, res) => {
    // Resolve only after the request record and all outgoing messages commit together.
    // Broker availability is independent of durable acceptance.
    res.status(202).json(await runtime.store.accept(req.body));
  });
  app.post("/v1/legacy-events", async (req, res) => {
    if (
      Array.isArray(req.body?.messages) &&
      req.body.messages.some(
        (message) =>
          message &&
          ["tenant_id", "encounter_id", "version"].some(
            (field) => message[field] !== undefined,
          ),
      )
    )
      return res
        .status(400)
        .json({ error: "Use /v1/events for ordered messages." });
    res
      .status(202)
      .json(await runtime.store.accept(req.body, { allowLegacy: true }));
  });
  app.get("/api/state", async (_req, res) =>
    res.json({
      ...(await runtime.snapshot()),
      storage: { mode: "centralized", owner: "event-intake" },
    }),
  );
  app.post("/api/producer", async (req, res) => {
    await runtime.setProducer(req.body?.enabled);
    res.json({ ok: true });
  });
  app.post("/api/groups/:id", async (req, res) => {
    await runtime.setGroup(req.params.id, req.body?.enabled);
    res.json({ ok: true });
  });
  app.use((_req, res) =>
    res.status(404).json({ error: "Unknown intake endpoint." }),
  );
  app.use((error, _req, res, _next) => {
    const status = error.status || 503;
    if (status >= 500) console.error("Central intake:", error);
    res.status(status).json({
      error:
        status < 500
          ? error.message
          : "Central storage could not confirm acceptance. Retry the same request and message IDs.",
    });
  });
  return app;
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const store = await new MessageStore().init();
  const runtime = new MessageRuntime(store);
  const app = createIntakeApp(runtime);
  await runtime.start();
  const port = Number(process.env.PORT || 8089);
  const server = app.listen(port, "0.0.0.0", () =>
    console.log(`Central intake: http://localhost:${port}`),
  );
  let stopping = false;
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    server.close();
    await runtime.stop();
    await store.close();
  };
  process.once("SIGTERM", () =>
    stop().catch((error) => {
      console.error(error);
      process.exitCode = 1;
    }),
  );
  process.once("SIGINT", () =>
    stop().catch((error) => {
      console.error(error);
      process.exitCode = 1;
    }),
  );
}
