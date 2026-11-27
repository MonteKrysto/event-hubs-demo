import { setTimeout as sleep } from "node:timers/promises";
import { kafka, TOPIC } from "./client.js";
import { errorMessage } from "../../shared/errors.js";
export async function waitReady(timeout = 90000, topic = TOPIC) {
  const deadline = Date.now() + timeout;
  let lastError;
  while (Date.now() < deadline) {
    const client = kafka("fiber-readiness", 0).admin();
    try {
      await client.connect();
      // Metadata request only. No topic creation or other management operations.
      const metadata = await client.fetchTopicMetadata({ topics: [topic] });
      const entity = metadata.topics.find((row) => row.name === topic);
      if (entity?.partitions.length) {
        console.log(
          `READY: Kafka endpoint exposes ${topic} with ${entity.partitions.length} partitions`,
        );
        return;
      }
      lastError = "No topic partitions";
    } catch (error) {
      lastError = errorMessage(error);
    } finally {
      await client.disconnect();
    }
    await sleep(1000);
  }
  throw new Error(
    `Kafka readiness timed out: ${lastError}. Check emulator logs and ACCEPT_EULA=Y.`,
  );
}
