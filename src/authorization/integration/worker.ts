import { errorMessage, errorProperty } from "../../shared/errors.js";

import type { IntegrationDemo } from "./service.js";

export async function tick(integration: IntegrationDemo): Promise<void> {
  if (integration.running) return integration.running;
  integration.running = (async () => {
    const jobs = (
      await integration.history.pool
        .query(`SELECT event_id FROM integration_webhooks
        WHERE state IN ('queued','failed') AND next_attempt_at<=clock_timestamp()
          AND (lease_until IS NULL OR lease_until<clock_timestamp()) ORDER BY next_attempt_at LIMIT 5`)
    ).rows;
    for (const job of jobs) await integration.deliverWebhook(job.event_id);
    const checks = (
      await integration.history.pool
        .query(`SELECT scenario_id FROM integration_state WHERE automatic_recovery
        AND (last_recovery_attempt_at IS NULL OR last_recovery_attempt_at<clock_timestamp()-interval '30 seconds')
        AND (recovery_until IS NULL OR recovery_until<clock_timestamp()) LIMIT 5`)
    ).rows;
    for (const { scenario_id } of checks) {
      try {
        await integration.recover(scenario_id);
      } catch (error) {
        if (
          !errorProperty(error, "simulated") &&
          errorProperty(error, "status") !== 409
        )
          console.error(`API recovery failed: ${errorMessage(error)}`);
      }
    }
    await integration.pump();
  })().finally(() => {
    integration.running = null;
  });
  return integration.running;
}

export function start(
  integration: IntegrationDemo,
  baseUrl: string,
  { automatic = true } = {},
) {
  integration.baseUrl = baseUrl;
  integration.service.integration = integration;
  if (automatic) {
    integration.timer = setInterval(
      () =>
        integration
          .tick()
          .catch((error) =>
            console.error(`Integration worker failed: ${errorMessage(error)}`),
          ),
      1000,
    );
    integration.timer.unref();
  }
}

export async function stop(integration: IntegrationDemo) {
  clearInterval(integration.timer);
  await integration.running;
}
