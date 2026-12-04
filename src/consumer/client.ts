import type { ConsumerMonitor, ConsumerSnapshot } from "./ports.js";
import { AppError } from "../shared/errors.js";
import { isRecord } from "../shared/validation.js";

export class ConsumerClient implements ConsumerMonitor {
  constructor(
    private readonly baseUrl: string,
    private readonly apiKey: string,
  ) {
    if (!apiKey) throw new Error("Set DEMO_CONTROL_API_KEY.");
  }
  private async request(path: string, body?: unknown): Promise<unknown> {
    let response: Response;
    try {
      response = await fetch(new URL(path, this.baseUrl), {
        method: body === undefined ? "GET" : "POST",
        headers: {
          "x-demo-control-key": this.apiKey,
          "Content-Type": "application/json",
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(body === undefined ? 2000 : 30000),
      });
    } catch {
      throw new AppError(
        "Consumer monitoring is unavailable. Producer publication is independent.",
        503,
      );
    }
    const value: unknown = await response.json();
    if (!response.ok)
      throw new AppError(
        isRecord(value) && typeof value.error === "string"
          ? value.error
          : "Consumer request failed.",
        response.status,
      );
    return value;
  }
  async snapshot(): Promise<ConsumerSnapshot> {
    const value = await this.request("/api/state");
    if (
      !isRecord(value) ||
      typeof value.topic !== "string" ||
      !Array.isArray(value.groups)
    )
      throw new Error("Invalid consumer snapshot.");
    return value as ConsumerSnapshot;
  }
  setGroup(id: string, enabled: boolean) {
    return this.request(`/api/groups/${encodeURIComponent(id)}`, { enabled });
  }
}
