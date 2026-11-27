import type {
  Acceptance,
  IntakeRequest,
  RuntimeSnapshot,
} from "../messaging/contracts.js";
import type { IntakePort } from "./ports.js";
import { AppError } from "../shared/errors.js";
import { isRecord } from "../messaging/ordering.js";
export { demoRequest } from "../messaging/demo-request.js";
export type IntakeClientOptions = { baseUrl?: string; apiKey?: string };
export class IntakeClient implements IntakePort {
  readonly baseUrl: URL;
  readonly apiKey: string;
  constructor({
    baseUrl = process.env.INTAKE_BASE_URL || "http://localhost:58081",
    apiKey = process.env.INTAKE_API_KEY,
  }: IntakeClientOptions = {}) {
    this.baseUrl = new URL(baseUrl);
    if (!["http:", "https:"].includes(this.baseUrl.protocol))
      throw new Error("Use an HTTP(S) intake URL.");
    if (!apiKey)
      throw new Error("Set INTAKE_API_KEY for the centralized intake service.");
    this.apiKey = apiKey;
  }
  private async request<T>(path: string, body?: unknown): Promise<T> {
    let response: Response;
    try {
      response = await fetch(new URL(path, this.baseUrl), {
        method: body === undefined ? "GET" : "POST",
        headers: {
          "x-intake-api-key": this.apiKey,
          ...(body === undefined ? {} : { "Content-Type": "application/json" }),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(body === undefined ? 4000 : 30000),
      });
    } catch {
      throw new AppError(
        "Central intake is unavailable. Acceptance is unconfirmed. Retry with the same request and message IDs when available.",
        503,
      );
    }
    const result: unknown = await response.json();
    if (!response.ok)
      throw new AppError(
        isRecord(result) && typeof result.error === "string"
          ? result.error
          : "Central intake rejected this request.",
        response.status,
      );
    // This adapter is the typed client of our internal HTTP contract; the sender also verifies each acceptance.
    return result as T;
  }
  submit(request: IntakeRequest): Promise<Acceptance> {
    return this.request("/v1/events", request);
  }
  submitLegacy(request: IntakeRequest): Promise<Acceptance> {
    return this.request("/v1/legacy-events", request);
  }
  snapshot(): Promise<RuntimeSnapshot> {
    return this.request("/api/state");
  }
  setProducer(enabled: boolean): Promise<{ ok: boolean }> {
    return this.request("/api/producer", { enabled });
  }
  setGroup(id: string, enabled: boolean): Promise<{ ok: boolean }> {
    return this.request(`/api/groups/${encodeURIComponent(id)}`, { enabled });
  }
}
