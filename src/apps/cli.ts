import { runCli } from "../authorization/cli/run.js";
import { errorMessage } from "../shared/errors.js";
runCli(process.argv.slice(2)).catch((error) => {
  console.error(`ERROR: ${errorMessage(error)}`);
  process.exitCode = 1;
});
