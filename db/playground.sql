CREATE TABLE IF NOT EXISTS playground_controls (
  topic text PRIMARY KEY,
  producer_enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS playground_messages (
  sequence bigserial PRIMARY KEY,
  event_id uuid NOT NULL UNIQUE,
  topic text NOT NULL REFERENCES playground_controls(topic),
  body text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  sent_at timestamptz,
  partition_id integer,
  kafka_offset text,
  attempts integer NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  last_error text
);
CREATE INDEX IF NOT EXISTS playground_pending ON playground_messages(topic, sequence) WHERE sent_at IS NULL;
ALTER TABLE playground_messages ADD COLUMN IF NOT EXISTS application_id text NOT NULL DEFAULT 'demo-producer';
CREATE TABLE IF NOT EXISTS intake_requests (
  topic text NOT NULL REFERENCES playground_controls(topic),
  application_id text NOT NULL,
  request_id uuid NOT NULL,
  payload jsonb NOT NULL,
  accepted_count integer NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(topic, application_id, request_id)
);
CREATE TABLE IF NOT EXISTS intake_imports (
  name text PRIMARY KEY,
  details jsonb NOT NULL,
  imported_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS playground_groups (
  topic text NOT NULL REFERENCES playground_controls(topic),
  group_id text NOT NULL,
  label text NOT NULL,
  enabled boolean NOT NULL DEFAULT true,
  PRIMARY KEY(topic, group_id)
);
CREATE TABLE IF NOT EXISTS playground_received (
  id bigserial PRIMARY KEY,
  topic text NOT NULL,
  group_id text NOT NULL,
  event_id uuid NOT NULL,
  payload jsonb NOT NULL,
  partition_id integer NOT NULL,
  kafka_offset text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE(topic, group_id, event_id),
  FOREIGN KEY(topic, group_id) REFERENCES playground_groups(topic, group_id)
);
-- Existing unsequenced history stays unchanged. Only new ordered events use these cursors.
ALTER TABLE playground_messages ADD COLUMN IF NOT EXISTS ordering_key text;
ALTER TABLE playground_messages ADD COLUMN IF NOT EXISTS tenant_id text;
ALTER TABLE playground_messages ADD COLUMN IF NOT EXISTS encounter_id text;
ALTER TABLE playground_messages ADD COLUMN IF NOT EXISTS source_version bigint;
CREATE UNIQUE INDEX IF NOT EXISTS playground_message_version ON playground_messages(topic,ordering_key,source_version) WHERE ordering_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS playground_streams (
  topic text NOT NULL REFERENCES playground_controls(topic),
  ordering_key text NOT NULL,
  application_id text NOT NULL,
  tenant_id text NOT NULL,
  encounter_id text NOT NULL,
  published_version bigint NOT NULL DEFAULT 0,
  PRIMARY KEY(topic,ordering_key)
);
ALTER TABLE playground_received ADD COLUMN IF NOT EXISTS ordering_key text;
ALTER TABLE playground_received ADD COLUMN IF NOT EXISTS source_version bigint;
ALTER TABLE playground_received ADD COLUMN IF NOT EXISTS applied_at timestamptz;
CREATE SEQUENCE IF NOT EXISTS playground_apply_order;
ALTER TABLE playground_received ADD COLUMN IF NOT EXISTS applied_order bigint;
UPDATE playground_received SET applied_at=received_at WHERE ordering_key IS NULL AND applied_at IS NULL;
UPDATE playground_received SET applied_order=nextval('playground_apply_order') WHERE applied_at IS NOT NULL AND applied_order IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS playground_received_version ON playground_received(topic,group_id,ordering_key,source_version) WHERE ordering_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS playground_consumer_streams (
  topic text NOT NULL,
  group_id text NOT NULL,
  ordering_key text NOT NULL,
  last_version bigint NOT NULL DEFAULT 0,
  PRIMARY KEY(topic,group_id,ordering_key),
  FOREIGN KEY(topic,group_id) REFERENCES playground_groups(topic,group_id)
);
