import type { Request, Response } from "express";
export class SseChannel {
  private readonly listeners = new Set<Response>();
  connect(request: Request, response: Response): void {
    response.set({
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    response.flushHeaders();
    this.listeners.add(response);
    request.on("close", () => this.listeners.delete(response));
  }
  emit(event: string, data: unknown): void {
    for (const response of this.listeners) {
      if (response.writableLength > 1_000_000) {
        response.end();
        this.listeners.delete(response);
        continue;
      }
      this.send(response, event, data);
    }
  }
  send(response: Response, event: string, data: unknown): void {
    response.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
  }
  close(): void {
    for (const response of this.listeners) response.end();
    this.listeners.clear();
  }
}
