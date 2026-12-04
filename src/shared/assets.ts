import { fileURLToPath, pathToFileURL } from "node:url";
import { resolve } from "node:path";

// Compiled code lives under dist/server; database scripts stay at the project root.
export const ROOT = fileURLToPath(new URL("../../../", import.meta.url));
export const assetPath = (relative: string) => resolve(ROOT, relative);
export const assetUrl = (relative: string) =>
  pathToFileURL(assetPath(relative));
