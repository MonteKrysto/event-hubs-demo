import { DemoError } from "../demo/error.js";
export function cursor(value: unknown): string {
  const text = String(value);
  if (!/^\d{1,19}$/.test(text) || BigInt(text) > 9223372036854775807n)
    throw new DemoError("Invalid change-history position.");
  return text;
}
export function simulated(message: string): DemoError {
  const error = new DemoError(message, 503);
  error.simulated = true;
  return error;
}
