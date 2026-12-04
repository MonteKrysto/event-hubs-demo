import { AppStore } from "../producer/postgres/store.js";
import { OutboxPublisher } from "../producer/outbox-publisher.js";
import { ConsumerClient } from "../consumer/client.js";
import { kafka } from "../infrastructure/kafka/client.js";
import { createPlaygroundApp } from "../playground/http/app.js";
import {
  closeServer,
  installShutdown,
} from "../infrastructure/http/lifecycle.js";
const store = await new AppStore().init();
const consumers = new ConsumerClient(
  process.env.CONSUMER_MONITOR_URL || "http://localhost:58081",
  process.env.DEMO_CONTROL_API_KEY || "",
);
const sender = new OutboxPublisher(store, kafka);
await sender.start();
const web = createPlaygroundApp({ store, sender, consumers });
const port = Number(process.env.PORT || 8088);
const server = web.app.listen(port, "0.0.0.0", () =>
  console.log(`Messaging playground: http://localhost:${port}`),
);
installShutdown(async () => {
  await web.close();
  await closeServer(server);
  await sender.stop();
  await store.close();
});
