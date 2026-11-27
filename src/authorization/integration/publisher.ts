import type { PublicationAck } from "../models.js";

import { errorMessage } from "../../shared/errors.js";
import { randomUUID } from "node:crypto";

import type { IntegrationDemo } from "./service.js";

export async function publishOne(integration: IntegrationDemo) {
  const token = randomUUID();
  const job = await integration.history.transaction(async (client) => {
    const row = (
      await client.query(`SELECT o.event_id,i.event,i.scenario_id,o.attempts FROM integration_outbox o
        JOIN integration_inbox i USING (event_id) LEFT JOIN integration_state s USING (scenario_id)
        WHERE o.state='pending' AND o.next_attempt_at<=clock_timestamp()
          AND (o.lease_until IS NULL OR o.lease_until<clock_timestamp()) AND NOT COALESCE(s.publisher_paused,FALSE)
          AND NOT EXISTS (SELECT 1 FROM integration_outbox older JOIN integration_inbox oi USING (event_id)
            WHERE older.state='pending' AND oi.scenario_id=i.scenario_id
              AND (oi.event->>'source_sequence')::bigint<(i.event->>'source_sequence')::bigint)
        ORDER BY i.received_at FOR UPDATE OF o SKIP LOCKED LIMIT 1`)
    ).rows[0];
    if (row)
      await client.query(
        `UPDATE integration_outbox SET attempts=attempts+1,lease_token=$2,
        lease_until=clock_timestamp()+interval '2 minutes' WHERE event_id=$1`,
        [row.event_id, token],
      );
    return row;
  });
  if (!job) return false;
  let acknowledgment: PublicationAck | undefined, failure: unknown;
  try {
    const acks = await integration.service.publisher([job.event]);
    if (!Array.isArray(acks) || acks.length !== 1 || acks[0].offset == null)
      throw new Error("Event Hubs did not return an acknowledgment.");
    acknowledgment = acks[0];
  } catch (error) {
    failure = error;
  }
  await integration.history.transaction(async (client) => {
    const updated = await client.query(
      `UPDATE integration_outbox SET state=$3,last_error=$4,
        next_attempt_at=clock_timestamp()+($5 * interval '1 second'),sent_at=CASE WHEN $3='sent' THEN clock_timestamp() ELSE NULL END,
        lease_token=NULL,lease_until=NULL WHERE event_id=$1 AND lease_token=$2 RETURNING event_id`,
      [
        job.event_id,
        token,
        failure ? "pending" : "sent",
        (failure ? errorMessage(failure) : null) || null,
        Math.min(60, 2 ** Math.min(job.attempts, 6)),
      ],
    );
    if (!updated.rowCount) return;
    await client.query(
      "UPDATE ui_publications SET publication_state=$2,acknowledgment=$3,error=$4,updated_at=clock_timestamp() WHERE event_id=$1",
      [
        job.event_id,
        failure ? "unconfirmed" : "published",
        acknowledgment || null,
        (failure ? errorMessage(failure) : null) || null,
      ],
    );
    await integration.activity(
      client,
      job.scenario_id,
      job.event_id,
      failure ? "publish_failed" : "published",
      failure
        ? `Update ${job.event.source_sequence} is safely queued. Event Hubs publication failed; it will be retried.`
        : `Event Hubs accepted update ${job.event.source_sequence}. The Kafka receiver can now save it to shared history.`,
    );
  });
  if (failure)
    console.error(`Outbox publication failed: ${errorMessage(failure)}`);
  return true;
}

export async function pump(integration: IntegrationDemo, limit = 10) {
  for (let i = 0; i < limit && (await integration.publishOne()); i++) {
    /* bounded work per tick */
  }
}
