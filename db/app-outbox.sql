-- A cleanup must never discard an uncompleted HTTP-to-Kafka migration.
DO $$
DECLARE direct_ready boolean := false;
BEGIN
  IF to_regclass('app_migrations') IS NOT NULL THEN
    SELECT EXISTS(SELECT 1 FROM app_migrations WHERE name='direct-kafka-v1') INTO direct_ready;
  END IF;
  IF NOT direct_ready AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='app_outbox' AND column_name='handed_off_at') THEN
    IF EXISTS(SELECT 1 FROM app_outbox WHERE handed_off_at IS NOT NULL) THEN
      RAISE EXCEPTION 'Complete the direct Kafka migration before removing HTTP handoff metadata.';
    END IF;
  END IF;
END $$;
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
  ordering_key text,
  first_version bigint,
  last_version bigint,
  published_at timestamptz
);
CREATE TABLE IF NOT EXISTS app_messages (
  sequence bigserial PRIMARY KEY,
  event_id uuid NOT NULL UNIQUE,
  application_id text NOT NULL REFERENCES app_settings(application_id),
  body text NOT NULL,
  request_id uuid NOT NULL REFERENCES app_outbox(request_id),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  tenant_id text,
  encounter_id text,
  source_version bigint,
  sent_at timestamptz,
  partition_id integer,
  kafka_offset text,
  attempts integer NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  last_error text,
  broker_payload jsonb
);
CREATE TABLE IF NOT EXISTS app_streams (
  application_id text NOT NULL REFERENCES app_settings(application_id),
  tenant_id text NOT NULL,
  encounter_id text NOT NULL,
  last_version bigint NOT NULL DEFAULT 0 CHECK(last_version>=0),
  published_version bigint NOT NULL DEFAULT 0,
  PRIMARY KEY(application_id,tenant_id,encounter_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS app_message_version ON app_messages(application_id,tenant_id,encounter_id,source_version) WHERE source_version IS NOT NULL;
CREATE INDEX IF NOT EXISTS app_messages_pending ON app_messages(application_id,sequence) WHERE sent_at IS NULL;
DROP INDEX IF EXISTS app_outbox_pending;
DROP INDEX IF EXISTS app_outbox_stream_pending;
ALTER TABLE app_outbox DROP COLUMN IF EXISTS handed_off_at;
ALTER TABLE app_outbox DROP COLUMN IF EXISTS attempts;
ALTER TABLE app_outbox DROP COLUMN IF EXISTS last_error;
ALTER TABLE app_outbox DROP COLUMN IF EXISTS next_attempt_at;
DROP TABLE IF EXISTS app_migrations;
