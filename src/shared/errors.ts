export class AppError extends Error {
  constructor(
    message: string,
    readonly status = 400,
    readonly simulated = false,
  ) {
    super(message);
  }
}
export const errorMessage = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);
export const errorStatus = (error: unknown): number | undefined =>
  error !== null &&
  typeof error === "object" &&
  "status" in error &&
  typeof error.status === "number"
    ? error.status
    : undefined;
export const errorProperty = (error: unknown, key: string): unknown =>
  error !== null && typeof error === "object"
    ? Reflect.get(error, key)
    : undefined;
