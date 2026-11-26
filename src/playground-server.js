import express from "express";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { IntakeClient, demoRequest } from "./intake-client.js";
import { AppStore, AppSender } from "./app-outbox.js";

export function createPlaygroundApp(intake, { localStore, sender } = {}) {
  const app = express();
  const listeners = new Set();
  let refreshing;
  let revision = 0;
  let centralState;
  let centralSeen = null;
  const instance = crypto.randomUUID();
  app.disable("x-powered-by");
  app.use("/api", (req, res, next) => {
    res.set("Cache-Control", "no-store");
    if (req.method === "POST") {
      if (!req.is("application/json"))
        return res.status(415).json({ error: "Send JSON for this action." });
      const origin = req.get("origin");
      try {
        if (origin && new URL(origin).host !== req.get("host"))
          return res.status(403).json({
            error: "Open the demo locally before performing this action.",
          });
      } catch {
        return res.status(403).json({ error: "Invalid request origin." });
      }
    }
    next();
  });
  app.use(express.json({ limit: "4kb" }));
  const emit = (event, data) => {
    for (const response of listeners) {
      if (response.writableLength > 1_000_000) {
        response.end();
        listeners.delete(response);
        continue;
      }
      response.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    }
  };
  const refresh = () => {
    refreshing ??= (async () => {
      const local = localStore ? await localStore.snapshot() : null;
      let available = true;
      let centralError = null;
      try {
        centralState = await intake.snapshot();
        centralSeen = new Date().toISOString();
      } catch (error) {
        if (!local) throw error;
        available = false;
        centralError = error.message;
      }
      const central = centralState || {
        topic: "demo-messages",
        counts: { created: 0, sent: 0, queued: 0 },
        messages: [],
        groups: [],
        producer_enabled: true,
        producer: { status: "starting", error: null },
      };
      if (!local) return central;
      const messages = new Map(
        central.messages.map((row) => [
          row.event_id,
          { ...row, stage: row.sent_at ? "sent" : "central" },
        ]),
      );
      for (const row of local.messages) {
        const remote = messages.get(row.event_id);
        messages.set(row.event_id, {
          ...remote,
          ...row,
          sent_at: remote?.sent_at || null,
          partition_id: remote?.partition_id ?? null,
          kafka_offset: remote?.kafka_offset ?? null,
          last_error: row.handed_off_at
            ? remote?.last_error || null
            : row.last_error,
          stage: !row.handed_off_at
            ? "local"
            : remote?.sent_at
              ? "sent"
              : remote
                ? "central"
                : "handed_off",
        });
      }
      return {
        ...central,
        messages: [...messages.values()]
          .sort((a, b) => new Date(b.created_at) - new Date(a.created_at))
          .slice(0, 100),
        producer_enabled: local.enabled,
        producer: sender.status,
        local: { ...local, messages: undefined },
        central: {
          available,
          error: centralError,
          last_seen_at: centralSeen,
          producer_enabled: central.producer_enabled,
          producer: central.producer,
        },
        storage: { mode: "local-and-central", owner: local.application_id },
      };
    })()
      .then((state) => {
        const snapshot = { ...state, revision: ++revision, instance };
        emit("state", snapshot);
        return snapshot;
      })
      .catch((error) => {
        emit("unavailable", {
          error: localStore
            ? "The application database is unavailable. New messages cannot be confirmed as saved."
            : "Central intake is unavailable. New messages cannot be confirmed as saved.",
        });
        throw error;
      })
      .finally(() => {
        refreshing = null;
      });
    return refreshing;
  };
  app.get("/api/state", async (_req, res) => res.json(await refresh()));
  app.get("/api/stream", async (req, res) => {
    res.set({
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.flushHeaders();
    listeners.add(res);
    req.on("close", () => listeners.delete(res));
    await refresh().catch(() => {});
  });
  app.post("/api/messages", async (req, res) => {
    if (localStore) {
      // Business records and the immutable outgoing batch commit in the app database.
      // No call to central intake is required to accept this local save.
      const result = await localStore.enqueue(
        req.body?.count,
        req.body?.request_id,
        req.body?.encounter,
      );
      res.status(201).json(result);
      refresh().catch(() => {});
      return;
    }
    const result = await intake.submit(demoRequest(req.body?.count));
    // This process owns no database. Only central intake can confirm the durable save.
    res
      .status(201)
      .json({ saved: result.accepted, request_id: result.request_id });
    refresh().catch(() => {});
  });
  app.post("/api/producer", async (req, res) => {
    if (sender) await sender.setEnabled(req.body?.enabled);
    else await intake.setProducer(req.body?.enabled);
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.post("/api/central-producer", async (req, res) => {
    await intake.setProducer(req.body?.enabled);
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.post("/api/groups/:id", async (req, res) => {
    await intake.setGroup(req.params.id, req.body?.enabled);
    res.json({ ok: true });
    refresh().catch(() => {});
  });
  app.use("/api", (_req, res) =>
    res.status(404).json({ error: "Unknown demo endpoint." }),
  );
  const dist = fileURLToPath(new URL("../dist/web/", import.meta.url));
  app.use(express.static(dist));
  app.get(["/", "/humata", "/flow"], (_req, res) =>
    res.sendFile(resolve(dist, "index.html")),
  );
  app.use((error, _req, res, _next) => {
    const status = error.status || 500;
    if (status >= 500) console.error("Messaging API:", error);
    if (!res.headersSent)
      res.status(status).json({
        error:
          status < 500 || status === 503
            ? error.message
            : "The application could not confirm this action. Retry a local save using the same request ID.",
      });
  });
  const timer = setInterval(() => refresh().catch(() => {}), 500);
  timer.unref();
  return {
    app,
    close: () => {
      clearInterval(timer);
      for (const res of listeners) res.end();
      listeners.clear();
    },
  };
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const intake = new IntakeClient();
  const store = await new AppStore().init();
  const sender = new AppSender(store, intake);
  await sender.start();
  const web = createPlaygroundApp(intake, { localStore: store, sender });
  const port = Number(process.env.PORT || 8088);
  const server = web.app.listen(port, "0.0.0.0", () =>
    console.log(`Messaging playground: http://localhost:${port}`),
  );
  let stopping = false;
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    web.close();
    server.close();
    await sender.stop();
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
