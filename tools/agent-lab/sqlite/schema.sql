-- Draft for synthetic experiments; not a deployed agent contract.
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

CREATE TABLE import_batch (
  batch_id INTEGER PRIMARY KEY,
  profile_id TEXT NOT NULL,
  format_version INTEGER NOT NULL CHECK (format_version > 0),
  capture_day TEXT,
  file_digest TEXT NOT NULL,
  imported_at_ms INTEGER NOT NULL CHECK (imported_at_ms >= 0),
  UNIQUE (profile_id, file_digest)
) STRICT;

CREATE TABLE observation (
  profile_id TEXT NOT NULL,
  observation_id TEXT NOT NULL,
  batch_id INTEGER REFERENCES import_batch(batch_id) ON DELETE SET NULL,
  observed_at_ms INTEGER NOT NULL CHECK (observed_at_ms >= 0),
  captured_at_ms INTEGER NOT NULL CHECK (captured_at_ms >= 0),
  scope_key TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('ui','http','timing','control','probe')),
  signal_code TEXT NOT NULL,
  document_id TEXT,
  document_seq INTEGER CHECK (document_seq > 0),
  identity_quality TEXT NOT NULL CHECK (identity_quality IN ('source_id','legacy_document_seq','diagnostic_only')),
  fields_json TEXT NOT NULL CHECK (json_valid(fields_json) AND json_type(fields_json)='object'),
  PRIMARY KEY (profile_id, observation_id)
) STRICT;

CREATE INDEX observation_digest_window ON observation(scope_key, observed_at_ms);
CREATE UNIQUE INDEX observation_document_seq ON observation(profile_id, document_id, document_seq)
  WHERE document_id IS NOT NULL AND document_seq IS NOT NULL AND identity_quality <> 'diagnostic_only';

CREATE TABLE kpi_fact_revision (
  authority TEXT NOT NULL,
  fact_key TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision > 0),
  scope_key TEXT NOT NULL,
  event_at_ms INTEGER NOT NULL CHECK (event_at_ms >= 0),
  metric_code TEXT NOT NULL,
  source_ref TEXT,
  status TEXT NOT NULL CHECK (status IN ('confirmed','corrected','retracted')),
  -- Integer units e.g. count, milliseconds, kopecks, or explicit scaled decimals.
  value_int INTEGER,
  unit TEXT NOT NULL,
  PRIMARY KEY (authority, fact_key, revision),
  CHECK (status='retracted' OR value_int IS NOT NULL)
) STRICT;
CREATE INDEX kpi_fact_time ON kpi_fact_revision(scope_key, metric_code, event_at_ms);

CREATE TABLE kpi_window_revision (
  scope_key TEXT NOT NULL,
  metric_code TEXT NOT NULL,
  start_ms INTEGER NOT NULL CHECK (start_ms >= 0),
  end_ms INTEGER NOT NULL CHECK (end_ms > start_ms),
  rule_version INTEGER NOT NULL CHECK (rule_version > 0),
  revision INTEGER NOT NULL CHECK (revision > 0),
  coverage TEXT NOT NULL CHECK (coverage IN ('partial','complete','unknown')),
  total_int INTEGER,
  sample_count INTEGER NOT NULL CHECK (sample_count >= 0),
  unit TEXT NOT NULL,
  -- Must remain distinguishable from measured zero.
  CHECK (sample_count > 0 OR total_int IS NULL),
  PRIMARY KEY (scope_key, metric_code, start_ms, end_ms, rule_version, revision)
) STRICT;

CREATE TABLE outbox (
  message_id TEXT PRIMARY KEY NOT NULL,
  schema_version INTEGER NOT NULL CHECK (schema_version > 0),
  stream TEXT NOT NULL CHECK (stream IN ('business_kpi','technical_state','technical_alert')),
  entity_key TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision > 0),
  payload_json TEXT NOT NULL CHECK (json_valid(payload_json) AND json_type(payload_json)='object'),
  queued_at_ms INTEGER NOT NULL CHECK (queued_at_ms >= 0),
  retry_at_ms INTEGER NOT NULL CHECK (retry_at_ms >= 0),
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','leased','acked','quarantined')),
  lease_token TEXT, lease_until_ms INTEGER,
  acked_at_ms INTEGER, receipt_id TEXT, last_error_code TEXT,
  UNIQUE (stream, entity_key, revision),
  CHECK ((state = 'leased' AND lease_token IS NOT NULL AND lease_until_ms IS NOT NULL)
         OR (state <> 'leased' AND lease_token IS NULL AND lease_until_ms IS NULL)),
  CHECK ((state = 'acked' AND acked_at_ms IS NOT NULL AND receipt_id IS NOT NULL)
         OR (state <> 'acked' AND acked_at_ms IS NULL AND receipt_id IS NULL))
) STRICT;

CREATE INDEX outbox_ready ON outbox(retry_at_ms, queued_at_ms, message_id) WHERE state='pending';
CREATE INDEX outbox_leases ON outbox(lease_until_ms) WHERE state='leased';

CREATE TRIGGER outbox_keep_message_immutable
BEFORE UPDATE OF message_id, schema_version, stream, entity_key, revision, payload_json, queued_at_ms ON outbox
BEGIN SELECT RAISE(ABORT, 'outbox identity and content are immutable'); END;

PRAGMA user_version=1;
