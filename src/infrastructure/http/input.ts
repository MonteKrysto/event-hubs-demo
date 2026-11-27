import type { Request } from "express";
import { AppError } from "../../shared/errors.js";
import { isRecord } from "../../shared/validation.js";
export function bodyRecord(value: unknown): Record<string, unknown> {
  if (!isRecord(value))
    throw new AppError("Send a JSON object for this action.");
  return value;
}
export function booleanInput(value: unknown): boolean {
  if (typeof value !== "boolean")
    throw new AppError("enabled must be true or false.");
  return value;
}
export function countInput(value: unknown): number {
  if (value !== 1 && value !== 100)
    throw new AppError("Choose 1 or 100 messages.");
  return value;
}
export function optionalString(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new AppError("Expected a text value.");
  return value;
}
export function pathParam(request: Request, name: string): string {
  const value = request.params[name];
  if (typeof value !== "string") throw new AppError(`Invalid ${name}.`);
  return value;
}
