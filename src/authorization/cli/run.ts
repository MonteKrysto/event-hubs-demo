import { writeFileSync } from "node:fs";
import { parseCli, help, type CliOptions } from "./arguments.js";
import { runDemo } from "./demo.js";
import { History } from "../postgres/history.js";
import { readJson } from "../../shared/assets.js";
import { scenario } from "../domain/scenario.js";
import { consume } from "../transport/consume.js";
import { publish } from "../transport/publish.js";
import { waitReady } from "../../infrastructure/kafka/readiness.js";
import type { Claim, Crosswalk } from "../models.js";
import { errorMessage } from "../../shared/errors.js";
const show = (value: unknown) => console.log(JSON.stringify(value, null, 2));
export async function runCli(args: string[]): Promise<void> {
  const { values, positionals } = parseCli(args),
    [command] = positionals;
  if (values.help || !command) {
    console.log(help);
    return;
  }
  if (
    ![
      "ready",
      "sink",
      "sample",
      "produce",
      "inspect",
      "flow-pull",
      "demo",
    ].includes(command) ||
    positionals.length !== 1
  )
    throw new Error(help);
  if (command === "sample") {
    const events = scenario();
    if (values.output)
      writeFileSync(values.output, `${JSON.stringify(events, null, 2)}\n`);
    show(events);
    return;
  }
  if (command === "ready") {
    await waitReady();
    return;
  }
  if (command === "produce" && values.file) {
    await waitReady();
    await publish(readJson(values.file), { duplicate: values.duplicate });
    return;
  }
  const history = new History();
  try {
    await history.init();
    await runDatabaseCommand(history, command, values);
  } finally {
    await history.close();
  }
}
async function runDatabaseCommand(
  history: History,
  command: string,
  values: CliOptions,
): Promise<void> {
  if (command === "sink") {
    await runSink(history);
    return;
  }
  if (command === "produce") {
    await waitReady();
    await publish(await history.savedScenario(), {
      duplicate: values.duplicate,
    });
    return;
  }
  if (command === "inspect") {
    show(await history.inspect());
    return;
  }
  if (command === "flow-pull") {
    show(
      await history.pull(
        readJson<Crosswalk[]>(values.crosswalk),
        readJson<Claim[]>(values.claims),
      ),
    );
    return;
  }
  await runDemo(history, values);
}
async function runSink(history: History): Promise<void> {
  await waitReady();
  const sink = await consume(history);
  const stop = () =>
    sink.stop().catch((error) => {
      console.error(errorMessage(error));
      process.exitCode = 1;
    });
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  try {
    await sink.done;
  } finally {
    process.removeListener("SIGTERM", stop);
    process.removeListener("SIGINT", stop);
    await sink.stop();
  }
}
