"""Ordered DDL for the shared KPI, camera and Edge SQLite file. No migrations on import."""

V1_KPI = (
    """CREATE TABLE binding (id INTEGER PRIMARY KEY CHECK(id=1),
         mode TEXT NOT NULL, agent_code TEXT NOT NULL)""",
    """CREATE TABLE profiles (version INTEGER PRIMARY KEY, map BLOB NOT NULL)""",
    """CREATE TABLE latest (pvz TEXT NOT NULL, day TEXT NOT NULL,
         observed_at TEXT NOT NULL, revision INTEGER NOT NULL,
         PRIMARY KEY(pvz,day), FOREIGN KEY(pvz,day,revision) REFERENCES facts(pvz,day,revision))""",
    """CREATE TABLE facts (pvz TEXT NOT NULL, day TEXT NOT NULL, revision INTEGER NOT NULL,
         observed_at TEXT NOT NULL, issued INTEGER NOT NULL, direct INTEGER NOT NULL,
         returned INTEGER NOT NULL, PRIMARY KEY(pvz,day,revision))""",
    """CREATE TABLE outbox (message_id TEXT PRIMARY KEY NOT NULL,
         pvz TEXT NOT NULL, day TEXT NOT NULL, revision INTEGER NOT NULL,
         schema_version INTEGER NOT NULL REFERENCES profiles(version),
         payload BLOB NOT NULL, queued_at_ms INTEGER NOT NULL, retry_at_ms INTEGER NOT NULL,
         attempts INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending'
           CHECK(state IN ('pending','leased','acked','quarantined')),
         lease_token TEXT, lease_until_ms INTEGER, receipt_id TEXT, acked_at_ms INTEGER,
         last_error_code TEXT,
         UNIQUE(pvz,day,revision),
         FOREIGN KEY(pvz,day,revision) REFERENCES facts(pvz,day,revision),
         CHECK((state='leased' AND lease_token IS NOT NULL AND lease_until_ms IS NOT NULL)
           OR (state<>'leased' AND lease_token IS NULL AND lease_until_ms IS NULL)),
         CHECK((state='acked' AND receipt_id IS NOT NULL AND acked_at_ms IS NOT NULL)
           OR (state<>'acked' AND receipt_id IS NULL AND acked_at_ms IS NULL)))""",
    """CREATE INDEX outbox_ready ON outbox(retry_at_ms,queued_at_ms,message_id)
         WHERE state='pending'""",
    """CREATE INDEX outbox_expiry ON outbox(lease_until_ms) WHERE state='leased'""",
    """CREATE TRIGGER outbox_immutable BEFORE UPDATE OF
         message_id,pvz,day,revision,schema_version,payload,queued_at_ms ON outbox
         BEGIN SELECT RAISE(ABORT,'immutable outbox'); END""",
)

V1_HOME = "CREATE TABLE installation_home(id INTEGER PRIMARY KEY CHECK(id=1), point TEXT NOT NULL)"

V2_CAMERA = (
    """CREATE TABLE camera_profiles (version INTEGER PRIMARY KEY, map BLOB NOT NULL)""",
    """CREATE TABLE camera_facts (entity_key TEXT NOT NULL, revision INTEGER NOT NULL,
         observed_at TEXT NOT NULL, valid_until TEXT NOT NULL, evidence_at TEXT,
         quality TEXT NOT NULL, reason TEXT NOT NULL, value INTEGER CHECK(value IN (0,1)),
         PRIMARY KEY(entity_key,revision))""",
    """CREATE TABLE camera_latest (entity_key TEXT PRIMARY KEY NOT NULL, revision INTEGER NOT NULL,
         observed_at TEXT NOT NULL, valid_until TEXT NOT NULL, evidence_at TEXT,
         quality TEXT NOT NULL, reason TEXT NOT NULL, value INTEGER CHECK(value IN (0,1)),
         last_known_value INTEGER CHECK(last_known_value IN (0,1)),
         last_known_observed_at TEXT, last_known_valid_until TEXT, last_known_evidence_at TEXT,
         last_known_quality TEXT, last_known_reason TEXT,
         FOREIGN KEY(entity_key,revision) REFERENCES camera_facts(entity_key,revision))""",
)
V2_OUTBOX = """CREATE TABLE outbox_v2 (
    message_id TEXT PRIMARY KEY NOT NULL,
    stream TEXT NOT NULL CHECK(stream IN ('pvz_daily_kpi','technical_state')),
    pvz TEXT, day TEXT, camera_key TEXT,
    revision INTEGER NOT NULL, schema_version INTEGER, camera_schema_version INTEGER,
    payload BLOB NOT NULL, queued_at_ms INTEGER NOT NULL, retry_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending'
      CHECK(state IN ('pending','leased','acked','quarantined')),
    lease_token TEXT, lease_until_ms INTEGER, receipt_id TEXT, acked_at_ms INTEGER, last_error_code TEXT,
    UNIQUE(pvz,day,revision), UNIQUE(camera_key,revision),
    FOREIGN KEY(pvz,day,revision) REFERENCES facts(pvz,day,revision),
    FOREIGN KEY(camera_key,revision) REFERENCES camera_facts(entity_key,revision),
    FOREIGN KEY(schema_version) REFERENCES profiles(version),
    FOREIGN KEY(camera_schema_version) REFERENCES camera_profiles(version),
    CHECK((stream='pvz_daily_kpi' AND pvz IS NOT NULL AND day IS NOT NULL AND schema_version IS NOT NULL
       AND camera_key IS NULL AND camera_schema_version IS NULL)
       OR (stream='technical_state' AND pvz IS NULL AND day IS NULL AND schema_version IS NULL
       AND camera_key IS NOT NULL AND camera_schema_version IS NOT NULL)),
    CHECK((state='leased' AND lease_token IS NOT NULL AND lease_until_ms IS NOT NULL)
       OR (state<>'leased' AND lease_token IS NULL AND lease_until_ms IS NULL)),
    CHECK((state='acked' AND receipt_id IS NOT NULL AND acked_at_ms IS NOT NULL)
       OR (state<>'acked' AND receipt_id IS NULL AND acked_at_ms IS NULL)))"""
V2_INDEXES = (
    """CREATE INDEX outbox_ready ON outbox(stream,retry_at_ms,queued_at_ms,message_id) WHERE state='pending'""",
    """CREATE INDEX outbox_expiry ON outbox(stream,lease_until_ms) WHERE state='leased'""",
    """CREATE TRIGGER outbox_immutable BEFORE UPDATE OF
         message_id,stream,pvz,day,camera_key,revision,schema_version,camera_schema_version,payload,queued_at_ms ON outbox
         BEGIN SELECT RAISE(ABORT,'immutable outbox'); END""",
)

EDGE_TABLES = {"snapshot":"edge_observation", "diagnostic":"edge_diagnostic", "snapshot-batch":"edge_capture_receipt"}
V3_EDGE = (
    "CREATE TABLE edge_binding (id INTEGER PRIMARY KEY CHECK(id=1), point TEXT NOT NULL, profile TEXT NOT NULL)",
    """CREATE TABLE edge_ingress_receipt (batch_id TEXT PRIMARY KEY NOT NULL,digest BLOB NOT NULL,
         receipt TEXT NOT NULL,result BLOB NOT NULL,saved_at_ms INTEGER NOT NULL)""",
    """CREATE TABLE edge_file_progress (digest TEXT PRIMARY KEY NOT NULL, next_index INTEGER NOT NULL,
         inserted INTEGER NOT NULL, duplicates INTEGER NOT NULL, total INTEGER NOT NULL)""",
    *(stmt for table in EDGE_TABLES.values() for stmt in (
        f"CREATE TABLE {table} (key TEXT PRIMARY KEY NOT NULL, day TEXT NOT NULL, body BLOB NOT NULL)",
        f"CREATE INDEX {table}_day ON {table}(day,key)",
    )),
)

V4_EDGE = (
    "CREATE TABLE edge_live_keys (kind TEXT NOT NULL,key TEXT NOT NULL, PRIMARY KEY(kind,key))",
    "CREATE TABLE edge_wire_profiles (version INTEGER PRIMARY KEY,map BLOB NOT NULL)",
    """CREATE TABLE edge_summaries (entity_key TEXT NOT NULL, revision INTEGER NOT NULL,
           fact BLOB NOT NULL, provenance BLOB NOT NULL, PRIMARY KEY(entity_key,revision))""",
)

V4_OUTBOX = """CREATE TABLE outbox_v4 (
    message_id TEXT PRIMARY KEY NOT NULL,
    stream TEXT NOT NULL CHECK(stream IN ('pvz_daily_kpi','technical_state','edge_capture_diagnostics')),
    pvz TEXT, day TEXT, camera_key TEXT, edge_key TEXT, edge_schema_version INTEGER,
    revision INTEGER NOT NULL, schema_version INTEGER, camera_schema_version INTEGER,
    payload BLOB NOT NULL, queued_at_ms INTEGER NOT NULL, retry_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending'
      CHECK(state IN ('pending','leased','acked','quarantined')),
    lease_token TEXT, lease_until_ms INTEGER, receipt_id TEXT, acked_at_ms INTEGER, last_error_code TEXT,
    UNIQUE(pvz,day,revision), UNIQUE(camera_key,revision), UNIQUE(edge_key,revision),
    FOREIGN KEY(pvz,day,revision) REFERENCES facts(pvz,day,revision),
    FOREIGN KEY(camera_key,revision) REFERENCES camera_facts(entity_key,revision),
    FOREIGN KEY(schema_version) REFERENCES profiles(version),
    FOREIGN KEY(camera_schema_version) REFERENCES camera_profiles(version),
    FOREIGN KEY(edge_key,revision) REFERENCES edge_summaries(entity_key,revision),
    FOREIGN KEY(edge_schema_version) REFERENCES edge_wire_profiles(version),
    CHECK((stream='pvz_daily_kpi' AND pvz IS NOT NULL AND day IS NOT NULL AND schema_version IS NOT NULL
       AND camera_key IS NULL AND camera_schema_version IS NULL AND edge_key IS NULL AND edge_schema_version IS NULL)
       OR (stream='technical_state' AND pvz IS NULL AND day IS NULL AND schema_version IS NULL
       AND camera_key IS NOT NULL AND camera_schema_version IS NOT NULL AND edge_key IS NULL AND edge_schema_version IS NULL)
       OR (stream='edge_capture_diagnostics' AND pvz IS NULL AND day IS NULL AND schema_version IS NULL
           AND camera_key IS NULL AND camera_schema_version IS NULL AND edge_key IS NOT NULL AND edge_schema_version IS NOT NULL)),
    CHECK((state='leased' AND lease_token IS NOT NULL AND lease_until_ms IS NOT NULL)
       OR (state<>'leased' AND lease_token IS NULL AND lease_until_ms IS NULL)),
    CHECK((state='acked' AND receipt_id IS NOT NULL AND acked_at_ms IS NOT NULL)
       OR (state<>'acked' AND receipt_id IS NULL AND acked_at_ms IS NULL)))"""
V4_INDEXES = (*V2_INDEXES[:2],
    """CREATE TRIGGER outbox_immutable BEFORE UPDATE OF
         message_id,stream,pvz,day,camera_key,revision,schema_version,camera_schema_version,edge_key,edge_schema_version,payload,queued_at_ms ON outbox
         BEGIN SELECT RAISE(ABORT,'immutable outbox'); END""",
)

V5_PRICE = (
    """CREATE TABLE edge_price_observation (key TEXT PRIMARY KEY NOT NULL, day TEXT NOT NULL,
         observed_at TEXT NOT NULL, source TEXT NOT NULL, quality BLOB NOT NULL,
         semantics BLOB NOT NULL)""",
    "CREATE INDEX edge_price_day ON edge_price_observation(day,source,key)",
    """CREATE TABLE edge_price_provenance (
         observation_key TEXT NOT NULL REFERENCES edge_price_observation(key),
         origin TEXT NOT NULL, origin_id TEXT NOT NULL, received_at TEXT NOT NULL, quality BLOB NOT NULL,
         PRIMARY KEY(observation_key,origin,origin_id))""",
    """CREATE TABLE edge_price_progress (digest TEXT NOT NULL, import_version INTEGER NOT NULL,
         next_index INTEGER NOT NULL, inserted INTEGER NOT NULL, duplicates INTEGER NOT NULL,
         total INTEGER NOT NULL, PRIMARY KEY(digest,import_version))""",
)
