import { kafka, TOPIC } from "../../infrastructure/kafka/client.js";
import type { History } from "../postgres/history.js";
import type { Consumer, EachMessagePayload } from "kafkajs";
export async function processMessage(
  history: Pick<History, "ingest">,
  consumer: Pick<Consumer, "commitOffsets">,
  { topic, partition, message }: EachMessagePayload,
) {
  const result = await history.ingest(message.value, message.key, {
    topic,
    partition,
    offset: message.offset,
  });
  // PostgreSQL commits first. Crashing here causes safe redelivery by event_id.
  // Offsets are 64-bit integers; do not round them through a JavaScript Number.
  await consumer.commitOffsets([
    { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
  ]);
  console.log(
    `SINK: ${result} partition=${partition} offset=${message.offset}`,
  );
}

export async function consume(
  history: History,
  { topic = TOPIC, groupId = process.env.KAFKA_GROUP_ID || "r1dp-sink" } = {},
) {
  const client = kafka("fiber-history-sink").consumer({
    groupId,
    allowAutoTopicCreation: false,
    sessionTimeout: 30000,
  });
  const heartbeatName = `sink:${topic}:${groupId}`;
  let lastHeartbeat = 0;
  let heartbeatWrite = Promise.resolve();
  const reportHeartbeat = (status: string) => {
    if (status === "connected" && Date.now() - lastHeartbeat < 2500) return;
    lastHeartbeat = Date.now();
    heartbeatWrite = heartbeatWrite
      .then(() => history.recordHeartbeat(heartbeatName, status))
      .catch((error) => console.error(`Receiver heartbeat: ${error.message}`));
  };
  reportHeartbeat("starting");
  client.on(client.events.GROUP_JOIN, () => reportHeartbeat("connected"));
  client.on(client.events.HEARTBEAT, () => reportHeartbeat("connected"));
  // Surface a crash to the CLI. Compose can restart it; uncommitted data replays.
  let finish: () => void = () => {};
  let fail: (error: unknown) => void = () => {};
  const done = new Promise<void>((resolve, reject) => {
    finish = resolve;
    fail = reject;
  });
  done.catch(() => {}); // CLI attaches its handler after startup.
  client.on(client.events.CRASH, ({ payload }) => {
    reportHeartbeat("failed");
    fail(payload.error);
  });
  try {
    await client.connect();
    await client.subscribe({ topics: [topic], fromBeginning: true });
    await client.run({
      autoCommit: false,
      eachMessage: (message) => processMessage(history, client, message),
    });
  } catch (error) {
    await client.disconnect();
    reportHeartbeat("failed");
    await heartbeatWrite;
    throw error;
  }
  console.log(`SINK: consuming ${topic}; group=${groupId}`);
  let stopping: Promise<void> | undefined;
  const stop = () => {
    stopping ??= (async () => {
      await client.stop();
      await client.disconnect();
      reportHeartbeat("stopped");
      await heartbeatWrite;
      finish();
    })();
    return stopping;
  };
  return { done, stop };
}
