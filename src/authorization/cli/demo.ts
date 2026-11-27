import { setTimeout as sleep } from "node:timers/promises";
import type { AuthEvent, PublicationAck, Claim, Crosswalk } from "../models.js";
import type { History } from "../postgres/history.js";
import type { CliOptions } from "./arguments.js";
import { readJson } from "../../shared/assets.js";
import { publish } from "../transport/publish.js";
import { waitReady } from "../../infrastructure/kafka/readiness.js";
const receiptKey = (topic: string, partition: number, offset: string) =>
  JSON.stringify([topic, partition, String(offset)]);
export async function runDemo(
  history: History,
  options: CliOptions,
): Promise<void> {
  const timeout = Number(options.timeout) * 1000;
  if (!Number.isFinite(timeout) || timeout <= 0)
    throw new Error("--timeout must be a positive number of seconds");
  await waitReady();
  const events = await history.savedScenario(),
    cursor = await history.receiptCursor();
  console.log("1. HUMATA: publishing four states plus a duplicate approval");
  const acks = await publish(events, { duplicate: true });
  if (acks.length !== 5)
    throw new Error("Expected five Kafka delivery acknowledgments");
  await waitForReceipts(history, events, acks, cursor, timeout);
  console.log(
    "2. HISTORY: all five deliveries received, four unique events persisted; triggering Flow's daily pull",
  );
  const report = await history.pull(
    readJson<Crosswalk[]>(options.crosswalk),
    readJson<Claim[]>(options.claims),
  );
  console.log(JSON.stringify(report, null, 2));
  const decision = report.decisions.find(
    (row) => row.claim_id === "CLAIM-DEMO-001",
  );
  if (
    decision?.recommendation !== "dispute_candidate" ||
    decision.event_id !== events.at(-1)!.event_id
  )
    throw new Error("Flow did not interpret the expected approval");
  console.log(
    "PASS: Kafka send + receive, PostgreSQL history, identity crosswalk, and Flow batch interpretation",
  );
}
async function waitForReceipts(
  history: History,
  events: AuthEvent[],
  acks: PublicationAck[],
  cursor: string,
  timeout: number,
): Promise<void> {
  const expected = new Set(
      acks.map((row) => receiptKey(row.topic, row.partition, row.offset)),
    ),
    deadline = Date.now() + timeout;
  while (true) {
    const received = new Set(
      (await history.events()).map((row) => row.event_id),
    );
    const accepted = new Set(
      (await history.receiptsAfter(cursor))
        .filter((row) => row.result !== "rejected")
        .map((row) =>
          receiptKey(row.topic, row.partition_id, row.kafka_offset),
        ),
    );
    if (
      events.every((event) => received.has(event.event_id)) &&
      [...expected].every((key) => accepted.has(key))
    )
      return;
    if (Date.now() >= deadline)
      throw new Error(
        "Sink did not record all delivery receipts. Check sink logs and inspect rejections.",
      );
    await sleep(250);
  }
}
