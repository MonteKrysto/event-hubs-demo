import { rmSync } from "node:fs";
// Delete only generated backend output; stale modules must not survive a rename or a failed build.
rmSync(new URL("../dist/server/", import.meta.url), {
  recursive: true,
  force: true,
});
