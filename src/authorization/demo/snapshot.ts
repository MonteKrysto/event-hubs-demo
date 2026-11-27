import type { DemoService } from "./service.js";

export async function snapshot(service: DemoService) {
  await service.activeScenario();
  return service.history.transaction(async (client) => {
    const current = (
      await client.query(
        "SELECT s.* FROM ui_scenarios s JOIN ui_state a ON a.scenario_id=s.id WHERE a.name='active'",
      )
    ).rows[0];
    const publications = (
      await client.query(
        "SELECT * FROM ui_publications WHERE scenario_id=$1 ORDER BY source_sequence DESC",
        [current.id],
      )
    ).rows;
    const events = await service.historyRows(client, current);
    const receipts = (
      await client.query(
        "SELECT r.* FROM receipts r JOIN ui_publications p ON p.event_id=r.event_id WHERE p.scenario_id=$1 ORDER BY r.id DESC",
        [current.id],
      )
    ).rows;
    const pull =
      (
        await client.query(
          "SELECT * FROM ui_pulls WHERE scenario_id=$1 ORDER BY id DESC LIMIT 1",
          [current.id],
        )
      ).rows[0] || null;
    const review = pull
      ? (
          await client.query(
            "SELECT * FROM ui_reviews WHERE pull_id=$1 ORDER BY id DESC LIMIT 1",
            [pull.id],
          )
        ).rows[0] || null
      : null;
    const heartbeat = (
      await client.query("SELECT * FROM service_heartbeats WHERE name=$1", [
        `sink:${process.env.EVENTHUB_NAME || "prior-authorization"}:${process.env.KAFKA_GROUP_ID || "r1dp-sink"}`,
      ])
    ).rows[0];
    return {
      scenario: current,
      encounters: (
        await client.query(
          "SELECT id,number,identity,claim,details,created_at FROM ui_scenarios ORDER BY number DESC",
        )
      ).rows,
      publications,
      events,
      receipts,
      pull,
      review,
      receiver: {
        status:
          heartbeat?.status === "connected" &&
          Date.now() - new Date(heartbeat.seen_at).getTime() < 15000
            ? "connected"
            : "unavailable",
        last_seen: heartbeat?.seen_at || null,
      },
      ...(service.integration
        ? {
            integration: await service.integration.snapshot(client, current.id),
          }
        : {}),
    };
  }, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
}
