import express, { type ErrorRequestHandler } from "express";
import { randomUUID } from "node:crypto";
import { assetPath } from "../../shared/assets.js";
import { errorMessage, errorStatus } from "../../shared/errors.js";
import { localApi } from "../../infrastructure/http/security.js";
import { SnapshotFeed } from "../../infrastructure/http/snapshot-feed.js";
import type { IntakePort } from "../../producer/ports.js";
import { PlaygroundSnapshot, type PlaygroundOptions } from "../snapshot.js";
import { registerRoutes } from "./routes.js";
export function createPlaygroundApp(
  intake: IntakePort,
  options: PlaygroundOptions = {},
) {
  const app = express(),
    instance = randomUUID();
  const reader = new PlaygroundSnapshot(intake, options);
  const unavailable = options.localStore
    ? "The application database is unavailable. New messages cannot be confirmed as saved."
    : "Central intake is unavailable. New messages cannot be confirmed as saved.";
  const feed = new SnapshotFeed(
    () => reader.read(),
    (state, revision) => ({ ...state, revision, instance }),
    500,
    unavailable,
  );
  app.disable("x-powered-by");
  app.use("/api", localApi);
  app.use(express.json({ limit: "4kb" }));
  app.get("/api/state", async (_req, res) => res.json(await feed.read()));
  app.get("/api/stream", async (req, res) => feed.connect(req, res));
  registerRoutes(app, intake, options, () => feed.read());
  app.use("/api", (_req, res) =>
    res.status(404).json({ error: "Unknown demo endpoint." }),
  );
  app.use(express.static(assetPath("dist/web")));
  app.get(["/", "/humata", "/flow"], (_req, res) =>
    res.sendFile(assetPath("dist/web/index.html")),
  );
  const errors: ErrorRequestHandler = (error: unknown, _req, res, _next) => {
    const status = errorStatus(error) || 500;
    if (status >= 500) console.error("Messaging API:", error);
    if (!res.headersSent)
      res.status(status).json({
        error:
          status < 500 || status === 503
            ? errorMessage(error)
            : "The application could not confirm this action. Retry a local save using the same request ID.",
      });
  };
  app.use(errors);
  return { app, close: () => feed.close() };
}
