import { AppError } from "../../shared/errors.js";
export class DemoError extends AppError {
  override simulated: boolean = false;
}
