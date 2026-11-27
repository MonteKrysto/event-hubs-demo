import { kafka, TOPIC } from "./client.js";
import { errorMessage } from "../../shared/errors.js";
export class BrokerHealth {
  state: { status: string; checked_at: string | null } = {
    status: "checking",
    checked_at: null,
  };
  private checking = false;
  private readonly timer: NodeJS.Timeout;
  constructor() {
    this.timer = setInterval(
      () =>
        this.check().catch((error) =>
          console.error("Broker health:", errorMessage(error)),
        ),
      10000,
    );
    this.timer.unref();
  }
  async check(): Promise<void> {
    if (this.checking) return;
    this.checking = true;
    const client = kafka("fiber-web-health", 0).admin();
    try {
      await client.connect();
      const metadata = await client.fetchTopicMetadata({ topics: [TOPIC] });
      if (
        !metadata.topics.find((topic) => topic.name === TOPIC)?.partitions
          .length
      )
        throw new Error("Topic is unavailable");
      this.state = {
        status: "connected",
        checked_at: new Date().toISOString(),
      };
    } catch {
      this.state = {
        status: "unavailable",
        checked_at: new Date().toISOString(),
      };
    } finally {
      await client.disconnect();
      this.checking = false;
    }
  }
  close(): void {
    clearInterval(this.timer);
  }
}
