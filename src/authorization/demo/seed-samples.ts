import type { PublicationRow, SampleSeedResult } from "../models.js";

import { sampleEncounters } from "./samples.js";
import { DemoError } from "./error.js";
import type { DemoService } from "./service.js";

export async function addSamples(
  service: DemoService,
): Promise<SampleSeedResult> {
  if (!service.loadingSamples) {
    service.loadingSamples = service.seedSamples().finally(() => {
      service.loadingSamples = null;
    });
  }
  return service.loadingSamples;
}

export async function seedSamples(
  service: DemoService,
): Promise<SampleSeedResult> {
  await service.activeScenario();
  // Create the case records without changing the encounter the user is viewing.
  const records = await service.history.transaction(async (client) => {
    await client.query(
      "SELECT pg_advisory_xact_lock(hashtext('fiber-ui-samples'))",
    );
    const records = [];
    for (const sample of sampleEncounters()) {
      const existing = await client.query(
        "SELECT * FROM ui_scenarios WHERE details->>'sample_key'=$1",
        [sample.sample_key],
      );
      const { statuses, ...details } = sample;
      records.push({
        sample,
        record:
          existing.rows[0] ||
          (await service.createScenario(
            client,
            { ...details, sample_seed_complete: false },
            false,
          )),
      });
    }
    return records;
  });
  let published = 0;
  for (const { sample, record } of records) {
    if (record.details.sample_seed_complete) continue;
    const attempts = (
      await service.history.pool.query<PublicationRow>(
        "SELECT * FROM ui_publications WHERE scenario_id=$1 ORDER BY source_sequence",
        [record.id],
      )
    ).rows;
    for (const [index, status] of sample.statuses.entries()) {
      const attempt = attempts[index];
      if (attempt) {
        if (attempt.event.status !== status)
          throw new DemoError(
            "This sample encounter was edited while being prepared. Its existing decisions have been kept.",
            409,
          );
        if (attempt.publication_state !== "published")
          await service.retry(record.id, attempt.event_id);
        continue;
      }
      const occurredAt = new Date(`${sample.service_date}T12:00:00Z`);
      occurredAt.setUTCDate(occurredAt.getUTCDate() - (10 - index));
      await service.send(
        record.id,
        { status, ...sample.suggested_authorization },
        { occurredAt: occurredAt.toISOString() },
      );
      published++;
    }
    await service.history.pool.query(
      "UPDATE ui_scenarios SET details=jsonb_set(details,'{sample_seed_complete}','true') WHERE id=$1",
      [record.id],
    );
  }
  return { encounters: records.length, events_published: published };
}
