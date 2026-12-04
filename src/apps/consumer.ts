import { kafka } from "../infrastructure/kafka/client.js";
import { ConsumerStore } from "../consumer/postgres/store.js";
import { consumerSnapshot } from "../consumer/postgres/snapshot.js";
import { ConsumerRuntime } from "../consumer/runtime.js";
import { createConsumerApp } from "../consumer/http/app.js";
import {
  closeServer,
  installShutdown,
} from "../infrastructure/http/lifecycle.js";

const key = process.env.DEMO_CONTROL_API_KEY;
if (!key) throw new Error("Set DEMO_CONTROL_API_KEY.");
const store = await new ConsumerStore().init();
const runtime = new ConsumerRuntime(
  store,
  () => consumerSnapshot(store),
  kafka,
);
await runtime.start();
const port = Number(process.env.PORT || 8089);
const server = createConsumerApp(runtime, key).listen(port, "0.0.0.0", () =>
  console.log(`Consumer monitor: ${port}`),
);
installShutdown(async () => {
  await closeServer(server);
  await runtime.stop();
  await store.close();
});
