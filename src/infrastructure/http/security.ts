import type { RequestHandler } from "express";
import { timingSafeEqual } from "node:crypto";
export const localApi: RequestHandler = (req, res, next) => {
  res.set("Cache-Control", "no-store");
  if (req.method === "POST") {
    if (!req.is("application/json")) {
      res.status(415).json({ error: "Send JSON for this action." });
      return;
    }
    const origin = req.get("origin");
    try {
      if (origin && new URL(origin).host !== req.get("host")) {
        res.status(403).json({
          error: "Open the demo locally before performing this action.",
        });
        return;
      }
    } catch {
      res.status(403).json({ error: "Invalid request origin." });
      return;
    }
  }
  next();
};
export function requireApiKey(apiKey: string): RequestHandler {
  return (req, res, next) => {
    res.set("Cache-Control", "no-store");
    const actual = Buffer.from(req.get("x-demo-control-key") || ""),
      expected = Buffer.from(apiKey);
    if (
      actual.length !== expected.length ||
      !timingSafeEqual(actual, expected)
    ) {
      res
        .status(401)
        .json({ error: "A valid demo control API key is required." });
      return;
    }
    if (req.method === "POST" && !req.is("application/json")) {
      res.status(415).json({ error: "Send JSON for this action." });
      return;
    }
    next();
  };
}
