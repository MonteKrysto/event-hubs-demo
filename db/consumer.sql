-- Preserve existing inboxes and group identities before removing the retired queue.
DO $$
BEGIN
  IF to_regclass('playground_messages') IS NOT NULL THEN
    IF EXISTS(SELECT 1 FROM playground_messages WHERE sent_at IS NULL) THEN
      RAISE EXCEPTION 'The retired publishing queue still has pending events. Recover that backlog before cleanup.';
    END IF;
  END IF;
  IF to_regclass('consumer_groups') IS NULL AND to_regclass('playground_groups') IS NOT NULL THEN
    ALTER TABLE playground_groups RENAME TO consumer_groups;
  END IF;
  IF to_regclass('consumer_inbox') IS NULL AND to_regclass('playground_received') IS NOT NULL THEN
    ALTER TABLE playground_received RENAME TO consumer_inbox;
  END IF;
  IF to_regclass('consumer_streams') IS NULL AND to_regclass('playground_consumer_streams') IS NOT NULL THEN
    ALTER TABLE playground_consumer_streams RENAME TO consumer_streams;
  END IF;
  IF to_regclass('consumer_apply_order') IS NULL AND to_regclass('playground_apply_order') IS NOT NULL THEN
    ALTER SEQUENCE playground_apply_order RENAME TO consumer_apply_order;
  END IF;
  IF to_regclass('consumer_inbox_id_seq') IS NULL AND to_regclass('playground_received_id_seq') IS NOT NULL THEN
    ALTER SEQUENCE playground_received_id_seq RENAME TO consumer_inbox_id_seq;
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS consumer_groups (
  topic text NOT NULL,
  group_id text NOT NULL,
  label text NOT NULL,
  enabled boolean NOT NULL DEFAULT true,
  PRIMARY KEY(topic,group_id)
);
ALTER TABLE consumer_groups DROP CONSTRAINT IF EXISTS playground_groups_topic_fkey;
CREATE SEQUENCE IF NOT EXISTS consumer_apply_order;
CREATE TABLE IF NOT EXISTS consumer_inbox (
  id bigserial PRIMARY KEY,
  topic text NOT NULL,
  group_id text NOT NULL,
  event_id uuid NOT NULL,
  payload jsonb NOT NULL,
  partition_id integer NOT NULL,
  kafka_offset text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  ordering_key text,
  source_version bigint,
  source_application_id text,
  applied_at timestamptz,
  applied_order bigint,
  UNIQUE(topic,group_id,event_id),
  FOREIGN KEY(topic,group_id) REFERENCES consumer_groups(topic,group_id)
);
ALTER TABLE consumer_inbox ADD COLUMN IF NOT EXISTS source_application_id text;
DO $$
BEGIN
  IF to_regclass('playground_messages') IS NOT NULL THEN
    UPDATE consumer_inbox r SET source_application_id=COALESCE(r.payload->>'application_id',m.application_id)
    FROM playground_messages m WHERE m.event_id=r.event_id AND m.topic=r.topic AND r.source_application_id IS NULL;
  END IF;
END $$;
UPDATE consumer_inbox SET source_application_id=payload->>'application_id'
WHERE source_application_id IS NULL AND payload ? 'application_id';
CREATE UNIQUE INDEX IF NOT EXISTS consumer_inbox_version ON consumer_inbox(topic,group_id,ordering_key,source_version) WHERE ordering_key IS NOT NULL;
DROP INDEX IF EXISTS playground_received_version;
CREATE INDEX IF NOT EXISTS consumer_inbox_source ON consumer_inbox(topic,group_id,source_application_id,applied_order DESC);
CREATE TABLE IF NOT EXISTS consumer_streams (
  topic text NOT NULL,
  group_id text NOT NULL,
  ordering_key text NOT NULL,
  last_version bigint NOT NULL DEFAULT 0,
  PRIMARY KEY(topic,group_id,ordering_key),
  FOREIGN KEY(topic,group_id) REFERENCES consumer_groups(topic,group_id)
);
DROP TABLE IF EXISTS intake_requests;
DROP TABLE IF EXISTS intake_imports;
DROP TABLE IF EXISTS playground_streams;
DROP TABLE IF EXISTS playground_messages;
DROP TABLE IF EXISTS playground_controls;
