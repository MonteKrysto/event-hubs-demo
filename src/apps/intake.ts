import { kafka } from "../infrastructure/kafka/client.js";
import { MessageStore } from "../intake/postgres/store.js";
import { MessageRuntime } from "../delivery/runtime.js";
import { createIntakeApp } from "../intake/http/app.js";
import {
  closeServer,
  installShutdown,
} from "../infrastructure/http/lifecycle.js";
const store = await new MessageStore().init();
const runtime = new MessageRuntime(store, { clientFactory: kafka });
await runtime.start();
const port = Number(process.env.PORT || 8089);
const server = createIntakeApp({ runtime, store }).listen(port, "0.0.0.0", () =>
  console.log(`Central intake: http://localhost:${port}`),
);
installShutdown(async () => {
  await closeServer(server);
  await runtime.stop();
  await store.close();
});
