import type { Request, Response } from "express";
import { SseChannel } from "./sse.js";
export class SnapshotFeed<T, V> {
  private readonly channel = new SseChannel();
  private readonly timer: NodeJS.Timeout;
  private running: Promise<V> | null = null;
  private latest: V | undefined;
  private failed = false;
  private revision = 0;
  constructor(
    private readonly load: () => Promise<T>,
    private readonly decorate: (value: T, revision: number) => V,
    intervalMs: number,
    private readonly unavailableMessage: string,
  ) {
    this.timer = setInterval(() => this.read().catch(() => {}), intervalMs);
    this.timer.unref();
  }
  read(): Promise<V> {
    this.running ??= this.load()
      .then((value) => {
        this.latest = this.decorate(value, ++this.revision);
        this.failed = false;
        this.channel.emit("state", this.latest);
        return this.latest;
      })
      .catch((error) => {
        this.failed = true;
        this.channel.emit("unavailable", { error: this.unavailableMessage });
        throw error;
      })
      .finally(() => {
        this.running = null;
      });
    return this.running;
  }
  async connect(request: Request, response: Response): Promise<void> {
    this.channel.connect(request, response);
    if (this.latest) this.channel.send(response, "state", this.latest);
    if (this.failed)
      this.channel.send(response, "unavailable", {
        error: this.unavailableMessage,
      });
    await this.read().catch(() => {});
  }
  async close(): Promise<void> {
    clearInterval(this.timer);
    this.channel.close();
    // A database snapshot already in progress must finish before its pool/schema is closed.
    await this.running?.catch(() => {});
  }
}
