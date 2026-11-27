import type { GroupRow } from "../../messaging/contracts.js";

import type { MessageStore } from "./store.js";

export async function controls(store: MessageStore) {
  const { rows } = await store.pool.query(
    "SELECT * FROM playground_controls WHERE topic=$1",
    [store.topic],
  );
  return rows[0];
}

export async function setProducer(store: MessageStore, enabled: boolean) {
  if (typeof enabled !== "boolean")
    throw Object.assign(new Error("enabled must be true or false."), {
      status: 400,
    });
  await store.pool.query(
    "UPDATE playground_controls SET producer_enabled=$2 WHERE topic=$1",
    [store.topic, enabled],
  );
}

export async function groups(store: MessageStore) {
  return (
    await store.pool.query<GroupRow>(
      "SELECT * FROM playground_groups WHERE topic=$1 ORDER BY group_id",
      [store.topic],
    )
  ).rows;
}

export async function setGroup(
  store: MessageStore,
  groupId: string,
  enabled: boolean,
) {
  if (typeof enabled !== "boolean")
    throw Object.assign(new Error("enabled must be true or false."), {
      status: 400,
    });
  const result = await store.pool.query(
    "UPDATE playground_groups SET enabled=$3 WHERE topic=$1 AND group_id=$2",
    [store.topic, groupId, enabled],
  );
  if (!result.rowCount)
    throw Object.assign(new Error("Unknown consumer group."), {
      status: 404,
    });
}
