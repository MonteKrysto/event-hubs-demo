import { publish } from "../authorization/transport/publish.js";
import { History } from "../authorization/postgres/history.js";
import { DemoService } from "../authorization/demo/service.js";
import { createWebApp } from "../authorization/http/app.js";
import {
  closeServer,
  installShutdown,
} from "../infrastructure/http/lifecycle.js";
const history = await new History().init();
const web = createWebApp(new DemoService(history, publish));
web.checkBroker().catch(console.error);
const port = Number(process.env.PORT || 8088);
const server = web.app.listen(port, "0.0.0.0", () => {
  web.startWorkers(`http://127.0.0.1:${port}`);
  console.log(`Fiber demo: http://localhost:${port}`);
});
installShutdown(async () => {
  await web.close();
  await closeServer(server);
  await history.close();
});
