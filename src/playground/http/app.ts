import express, { type ErrorRequestHandler } from "express";
import { randomUUID } from "node:crypto";
import { assetPath } from "../../shared/assets.js";
import { errorMessage, errorStatus } from "../../shared/errors.js";
import { localApi } from "../../infrastructure/http/security.js";
import { SnapshotFeed } from "../../infrastructure/http/snapshot-feed.js";
import type { ProducerRepository } from "../../producer/publication-ports.js";
import {
  PlaygroundSnapshot,
  type PlaygroundDependencies,
} from "../snapshot.js";
import { registerRoutes } from "./routes.js";

export function createPlaygroundApp(
  dependencies: PlaygroundDependencies & { store: ProducerRepository },
) {
  const app = express(),
    instance = randomUUID(),
    reader = new PlaygroundSnapshot(dependencies);
  const feed = new SnapshotFeed(
    () => reader.read(),
    (state, revision) => ({ ...state, revision, instance }),
    500,
    "The application database is unavailable. New messages cannot be confirmed as saved.",
  );
  app.disable("x-powered-by");
  app.use("/api", localApi);
  app.use(express.json({ limit: "4kb" }));
  app.get("/api/state", async (_req, res) => res.json(await feed.read()));
  app.get("/api/stream", async (req, res) => feed.connect(req, res));
  registerRoutes(app, dependencies, () => feed.read());
  app.use("/api", (_req, res) =>
    res.status(404).json({ error: "Unknown demo endpoint." }),
  );
  app.use(express.static(assetPath("dist/web")));
  app.get("/", (_req, res) => res.sendFile(assetPath("dist/web/index.html")));
  const errors: ErrorRequestHandler = (error: unknown, _req, res, _next) => {
    const status = errorStatus(error) || 500;
    if (status >= 500) console.error("Messaging API:", error);
    if (!res.headersSent)
      res.status(status).json({
        error:
          status < 500 || status === 503
            ? errorMessage(error)
            : "The application could not confirm this save. Retry using the same request ID.",
      });
  };
  app.use(errors);
  return { app, close: () => feed.close() };
}
