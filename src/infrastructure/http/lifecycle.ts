import type { Server } from "node:http";
import { errorMessage } from "../../shared/errors.js";
export const closeServer = (server: Server): Promise<void> =>
  new Promise((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );
export function installShutdown(stop: () => Promise<void>): void {
  let stopping: Promise<void> | undefined;
  const shutdown = () => {
    stopping ??= stop().catch((error) => {
      console.error("Shutdown failed:", errorMessage(error));
      process.exitCode = 1;
    });
  };
  process.once("SIGTERM", shutdown);
  process.once("SIGINT", shutdown);
}
