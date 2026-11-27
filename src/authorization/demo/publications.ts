import type { AuthEvent, AuthInput, EventDelivery } from "../models.js";
import { errorMessage } from "../../shared/errors.js";

import { randomUUID } from "node:crypto";
import { scenario, validate } from "../domain/index.js";

import { demoEvidence } from "./evidence.js";

import { DemoError } from "./error.js";
import type { DemoService } from "./service.js";

export async function send(
  service: DemoService,
  id: string,
  input: AuthInput,
  { occurredAt }: { occurredAt?: string } = {},
): Promise<EventDelivery> {
  if (
    ![
      "not_required",
      "required",
      "attempted",
      "submitted",
      "approved",
      "denied",
    ].includes(input.status)
  )
    throw new DemoError("Choose a supported authorization status.");
  const event = await service.history.transaction(async (client) => {
    const current = await service.getScenario(client, id, true);
    const revision = await client.query(
      "SELECT COALESCE(MAX(source_sequence),0)+1 AS next FROM ui_publications WHERE scenario_id=$1",
      [id],
    );
    const template = scenario()[0];
    const event: AuthEvent = {
      ...template,
      event_id: randomUUID(),
      tenant_id: current.identity.tenant_id,
      source_account_id: current.identity.source_account_id,
      source_encounter_id: current.identity.source_encounter_id,
      source_sequence: Number(revision.rows[0].next),
      occurred_at: occurredAt || new Date().toISOString(),
      published_at: new Date().toISOString(),
      status: input.status as AuthEvent["status"],
    };
    if (input.status === "approved") {
      const number =
        typeof input.authorization_number === "string"
          ? input.authorization_number.trim()
          : "";
      if (!number || number.length > 80)
        throw new DemoError(
          "Enter an authorization number between 1 and 80 characters.",
        );
      Object.assign(event, {
        authorization_number: number,
        valid_from: input.valid_from,
        valid_to: input.valid_to,
      });
    }
    event.evidence = demoEvidence(event).reference;
    try {
      validate(event);
    } catch (error) {
      throw new DemoError(
        `Check the authorization details: ${errorMessage(error)}`,
      );
    }
    await client.query(
      `INSERT INTO ui_publications (event_id,scenario_id,source_sequence,event,publication_state)
        VALUES ($1,$2,$3,$4,'pending')`,
      [event.event_id, id, event.source_sequence, event],
    );
    if (service.integration)
      await service.integration.queueWebhook(client, id, event);
    return event;
  });
  if (service.integration) {
    const webhook = await service.integration.deliverWebhook(event.event_id);
    return { event, webhook };
  }
  return service.deliver(event);
}

export async function retry(
  service: DemoService,
  id: string,
  eventId: string,
): Promise<unknown> {
  await service.getScenario(service.history.pool, id);
  if (!/^[a-f0-9-]{36}$/i.test(eventId))
    throw new DemoError("Invalid event identifier.");
  const result = await service.history.pool.query(
    "SELECT event FROM ui_publications WHERE scenario_id=$1 AND event_id=$2",
    [id, eventId],
  );
  if (!result.rowCount)
    throw new DemoError("This event could not be found.", 404);
  if (service.integration) {
    return service.integration.replay(id, eventId);
  }
  await service.history.pool.query(
    "UPDATE ui_publications SET publication_state='pending',error=NULL,updated_at=clock_timestamp() WHERE event_id=$1",
    [eventId],
  );
  return service.deliver(result.rows[0].event);
}

export async function deliver(
  service: DemoService,
  event: AuthEvent,
): Promise<EventDelivery> {
  let acknowledgments;
  try {
    // Only the Kafka receiver writes to events. The web API records publication metadata.
    acknowledgments = await service.publisher([event]);
    if (
      !Array.isArray(acknowledgments) ||
      acknowledgments.length !== 1 ||
      acknowledgments[0].offset == null
    ) {
      throw new Error("No delivery acknowledgment was returned");
    }
  } catch (error) {
    await service.history.pool.query(
      "UPDATE ui_publications SET publication_state='unconfirmed',error=$2,updated_at=clock_timestamp() WHERE event_id=$1",
      [event.event_id, errorMessage(error)],
    );
    throw new DemoError(
      "Event Hubs did not confirm this delivery. You can retry the same event safely from its activity card.",
      502,
    );
  }
  await service.history.pool.query(
    "UPDATE ui_publications SET publication_state='published',acknowledgment=$2,error=NULL,updated_at=clock_timestamp() WHERE event_id=$1",
    [event.event_id, acknowledgments[0]],
  );
  return { event, acknowledgment: acknowledgments[0] };
}
