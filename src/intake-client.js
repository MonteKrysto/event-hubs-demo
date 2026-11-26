import { randomUUID } from "node:crypto";

export function demoRequest(
  count,
  identity = {
    tenant_id: "demo-customer",
    encounter_id: `example-${randomUUID()}`,
  },
) {
  if (![1, 100].includes(count))
    throw Object.assign(new Error("Choose 1 or 100 messages."), {
      status: 400,
    });
  return {
    application_id: "demo-producer",
    request_id: randomUUID(),
    messages: Array.from({ length: count }, (_, index) => ({
      id: randomUUID(),
      text: "Hello from the application",
      ...identity,
      version: String(index + 1),
    })),
  };
}

// This is a small HTTP adapter for the demo, not the future public SDK.
export class IntakeClient {
  constructor({
    baseUrl = process.env.INTAKE_BASE_URL || "http://localhost:58081",
    apiKey = process.env.INTAKE_API_KEY,
  } = {}) {
    this.baseUrl = new URL(baseUrl);
    if (!["http:", "https:"].includes(this.baseUrl.protocol))
      throw new Error("Use an HTTP(S) intake URL.");
    if (!apiKey)
      throw new Error("Set INTAKE_API_KEY for the centralized intake service.");
    this.apiKey = apiKey;
  }
  async request(path, body) {
    let response;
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
      throw Object.assign(
        new Error(
          "Central intake is unavailable. Acceptance is unconfirmed. Retry with the same request and message IDs when available.",
        ),
        { status: 503 },
      );
    }
    const result = await response.json();
    if (!response.ok)
      throw Object.assign(
        new Error(result.error || "Central intake rejected this request."),
        { status: response.status },
      );
    return result;
  }
  submit(request) {
    return this.request("/v1/events", request);
  }
  // Upgrade-only path for immutable outbox batches saved before encounter ordering existed.
  submitLegacy(request) {
    return this.request("/v1/legacy-events", request);
  }
  snapshot() {
    return this.request("/api/state");
  }
  setProducer(enabled) {
    return this.request("/api/producer", { enabled });
  }
  setGroup(id, enabled) {
    return this.request(`/api/groups/${encodeURIComponent(id)}`, { enabled });
  }
}
