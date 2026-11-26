CREATE TABLE IF NOT EXISTS app_settings (
  application_id text PRIMARY KEY,
  sender_enabled boolean NOT NULL DEFAULT true
);
CREATE TABLE IF NOT EXISTS app_outbox (
  request_id uuid PRIMARY KEY,
  application_id text NOT NULL REFERENCES app_settings(application_id),
  payload jsonb NOT NULL,
  message_count integer NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  handed_off_at timestamptz,
  attempts integer NOT NULL DEFAULT 0,
  last_error text,
  next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS app_outbox_pending ON app_outbox(application_id, created_at, request_id) WHERE handed_off_at IS NULL;
CREATE TABLE IF NOT EXISTS app_messages (
  sequence bigserial PRIMARY KEY,
  event_id uuid NOT NULL UNIQUE,
  application_id text NOT NULL REFERENCES app_settings(application_id),
  body text NOT NULL,
  request_id uuid NOT NULL REFERENCES app_outbox(request_id),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS app_streams (
  application_id text NOT NULL REFERENCES app_settings(application_id),
  tenant_id text NOT NULL,
  encounter_id text NOT NULL,
  last_version bigint NOT NULL DEFAULT 0 CHECK(last_version >= 0),
  PRIMARY KEY(application_id, tenant_id, encounter_id)
);
ALTER TABLE app_outbox ADD COLUMN IF NOT EXISTS ordering_key text;
ALTER TABLE app_outbox ADD COLUMN IF NOT EXISTS first_version bigint;
ALTER TABLE app_outbox ADD COLUMN IF NOT EXISTS last_version bigint;
ALTER TABLE app_messages ADD COLUMN IF NOT EXISTS tenant_id text;
ALTER TABLE app_messages ADD COLUMN IF NOT EXISTS encounter_id text;
ALTER TABLE app_messages ADD COLUMN IF NOT EXISTS source_version bigint;
CREATE UNIQUE INDEX IF NOT EXISTS app_message_version ON app_messages(application_id,tenant_id,encounter_id,source_version) WHERE source_version IS NOT NULL;
CREATE INDEX IF NOT EXISTS app_outbox_stream_pending ON app_outbox(application_id,ordering_key,first_version) WHERE handed_off_at IS NULL;
