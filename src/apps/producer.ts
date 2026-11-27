import { AppStore } from "../producer/postgres/store.js";
import { AppSender } from "../producer/outbox-sender.js";
import { IntakeClient } from "../producer/intake-client.js";
import { createPlaygroundApp } from "../playground/http/app.js";
import {
  closeServer,
  installShutdown,
} from "../infrastructure/http/lifecycle.js";
const store = await new AppStore().init();
const intake = new IntakeClient();
const sender = new AppSender(store, intake);
await sender.start();
const web = createPlaygroundApp(intake, { localStore: store, sender });
const port = Number(process.env.PORT || 8088);
const server = web.app.listen(port, "0.0.0.0", () =>
  console.log(`Messaging playground: http://localhost:${port}`),
);
installShutdown(async () => {
  web.close();
  await closeServer(server);
  await sender.stop();
  await store.close();
});
