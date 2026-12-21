"""One local SQLite database for daily KPI; trusted, dedicated local directory."""
from contextlib import contextmanager, closing
from dataclasses import dataclass
from itertools import zip_longest
import os
from pathlib import Path
import re
import sqlite3
import stat
from time import time_ns
from uuid import uuid4
from ....agent.storage import outbox as queue
from ....utils.delivery.pause import save_pause

from scheduler_runner.agent.identity import Installation

from ..kpi_contract import CODE, canonical_bytes, canonical_profile_bytes, make_message

_APPLICATION = {"test": 0x4B504954, "production": 0x4B504950}  # KPIT/KPIP
_SCHEMA_VERSION = 1
_MAX_INT = (1 << 63) - 1
_CHECKOUT = Path(__file__).resolve().parents[4]
_TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_DDL = (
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

_KPI = "pvz_daily_kpi"
_CAMERA = "technical_state"
_KPI_COLUMNS = ("message_id,pvz,day,revision,schema_version,payload,queued_at_ms,retry_at_ms,"
                "attempts,state,lease_token,lease_until_ms,receipt_id,acked_at_ms,last_error_code")
_V2_CAMERA = (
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
_V2_OUTBOX = """CREATE TABLE outbox_v2 (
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
_V2_INDEXES = (
    """CREATE INDEX outbox_ready ON outbox(stream,retry_at_ms,queued_at_ms,message_id) WHERE state='pending'""",
    """CREATE INDEX outbox_expiry ON outbox(stream,lease_until_ms) WHERE state='leased'""",
    """CREATE TRIGGER outbox_immutable BEFORE UPDATE OF
         message_id,stream,pvz,day,camera_key,revision,schema_version,camera_schema_version,payload,queued_at_ms ON outbox
         BEGIN SELECT RAISE(ABORT,'immutable outbox'); END""",
)

_V4_OUTBOX = """CREATE TABLE outbox_v4 (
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
_V4_INDEXES = (*_V2_INDEXES[:2],
    """CREATE TRIGGER outbox_immutable BEFORE UPDATE OF
         message_id,stream,pvz,day,camera_key,revision,schema_version,camera_schema_version,edge_key,edge_schema_version,payload,queued_at_ms ON outbox
         BEGIN SELECT RAISE(ABORT,'immutable outbox'); END""",
)


class StoreError(ValueError):
    """Fixed diagnostic code."""


@dataclass(frozen=True)
class RecordResult:
    status: str
    revision: int
    message_id: str | None = None


def _integer(value, minimum=0, maximum=_MAX_INT):
    if type(value) is not int or not minimum <= value <= maximum:
        raise StoreError("invalid_integer")


def _safe_path(path, *, directory=False, missing_ok=False):
    try:
        info = path.lstat()
    except FileNotFoundError:
        if missing_ok:
            return False
        raise StoreError("missing_storage_path") from None
    if (getattr(info, "st_file_attributes", 0) & 0x400 or
            not (stat.S_ISDIR(info.st_mode) if directory else
                 stat.S_ISREG(info.st_mode) and info.st_nlink == 1)):
        raise StoreError("unsafe_storage_path")
    return True


def _absolute(path):
    value = Path(path)
    if not value.is_absolute() or ".." in value.parts:
        raise StoreError("storage_path_not_explicit")
    return value


class KPIStore:
    """profile=None only opens an existing queue, and disables record()."""

    _stream = _KPI

    def __init__(self, db_path, *, state_root, mode, agent_code, profile=None,
                 busy_timeout_ms=1000, queue_limit=10_000, home_point=None):
        if type(mode) is not str or mode not in _APPLICATION or not isinstance(agent_code, str) or not CODE.fullmatch(agent_code):
            raise StoreError("invalid_storage_binding")
        _integer(busy_timeout_ms, 1, 10_000)
        _integer(queue_limit, 1)
        self._profile_map = None if profile is None else canonical_profile_bytes(profile)
        self._profile = profile
        self.installation = Installation(mode, agent_code, home_point) if home_point is not None else None
        self.mode, self.agent_code = mode, agent_code
        self._application = _APPLICATION[mode]
        self.queue_limit, self.busy_timeout_ms = queue_limit, busy_timeout_ms
        self.root, self.path = self.validate_location(db_path, state_root=state_root)
        exists = self._check_paths()
        if not exists:
            if profile is None:
                raise StoreError("missing_existing_queue")
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                raise StoreError("initialization_in_progress") from None
            os.close(fd)
            self._initialize()
        with closing(self._connect(read_only=True)) as db:
            self._verify(db)
            if profile is not None:
                self._bind_profile(db, insert=False)

    @staticmethod
    def validate_location(db_path, *, state_root):
        """Read-only preflight; actual opens repeat validation."""
        root, path = _absolute(state_root), _absolute(db_path)
        # One file immediately under the dedicated root; reject DOS aliases/ADS.
        if (path.parent != root or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.sqlite", path.name)
                or path.is_reserved() or root == _CHECKOUT or _CHECKOUT in root.parents):
            raise StoreError("invalid_storage_location")
        KPIStore._validate_paths(root, path)
        return root, path

    def _check_paths(self):
        return self._validate_paths(self.root, self.path)

    @staticmethod
    def _validate_paths(root, path):
        for p in (root, *root.parents):
            _safe_path(p, directory=True)
        if root.resolve() != root:
            raise StoreError("aliased_storage_root")
        exists = _safe_path(path, missing_ok=True)
        for suffix in ("-wal", "-shm", "-journal"):
            if _safe_path(path.with_name(path.name + suffix), missing_ok=True) and not exists:
                raise StoreError("orphaned_sqlite_sidecar")
        return exists

    def _connect(self, *, read_only=False, initialize=False):
        if not self._check_paths():
            raise StoreError("missing_existing_queue")
        if not initialize:
            with self.path.open("rb") as stream:
                header = stream.read(72)
            application = int.from_bytes(header[68:72], "big")
            if len(header) != 72 or header[:16] != b"SQLite format 3\0" or application not in _APPLICATION.values():
                raise StoreError("unknown_sqlite_file")
            if application != self._application:
                raise StoreError("sqlite_binding_mismatch")
        db = sqlite3.connect(self.path.as_uri() + ("?mode=ro" if read_only else "?mode=rw"),
                             uri=True, timeout=self.busy_timeout_ms / 1000, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    def _initialize(self):
        with closing(self._connect(initialize=True)) as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise StoreError("wal_unavailable")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            try:
                for statement in _DDL:
                    db.execute(statement)
                db.execute("INSERT INTO binding VALUES (1,?,?)", (self.mode, self.agent_code))
                if self.installation is not None:
                    db.execute("CREATE TABLE installation_home(id INTEGER PRIMARY KEY CHECK(id=1), point TEXT NOT NULL)")
                    db.execute("INSERT INTO installation_home VALUES (1,?)",(self.installation.home_point,))

                db.execute(f"PRAGMA application_id={self._application}")
                db.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _verify(self, db):
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if (db.execute("PRAGMA application_id").fetchone()[0] != self._application or
                version not in {_KPI:(1,2,3,4,5), _CAMERA:(2,3,4,5), "edge_capture_diagnostics":(4,5)}.get(self._stream,())):
            raise StoreError("unsupported_sqlite_schema")
        row = db.execute("SELECT mode,agent_code FROM binding WHERE id=1").fetchone()
        if row is None or tuple(row) != (self.mode, self.agent_code):
            raise StoreError("sqlite_binding_mismatch")
        if self.installation is not None and self._home(db) != self.installation.home_point:
            raise StoreError("installation_home_missing_or_mismatch")
        return version

    @staticmethod
    def _home(db):
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='installation_home' AND type='table'").fetchone():
            return None
        rows=db.execute("SELECT id,point FROM installation_home LIMIT 2").fetchall()
        if len(rows)!=1 or rows[0][0]!=1 or not CODE.fullmatch(rows[0][1]):
            raise StoreError("invalid_installation_home")
        return rows[0][1]

    def _scope(self, db):
        return (" AND stream=?", (self._stream,)) if self._verify(db) >= 2 else ("", ())

    def _check_queue_limit(self, db):
        scope, params = self._scope(db)
        if db.execute("SELECT count(*) FROM outbox WHERE state IN ('pending','leased')" + scope,
                      params).fetchone()[0] >= self.queue_limit:
            raise StoreError("outbox_full")

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db:
            self._verify(db)  # verify binding before mutating this file
            if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                raise StoreError("wal_unavailable")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE")
            try:
                self._verify(db)
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def verify_profile(self, profile):
        """Read-only check for the prospective writer's mapping and version."""
        profile_map = canonical_profile_bytes(profile)
        with closing(self._connect(read_only=True)) as db:
            row = db.execute("SELECT map FROM profiles WHERE version=?",
                             (profile.schema_version,)).fetchone()
            if row is not None and row[0] != profile_map:
                raise StoreError("profile_mapping_conflict")

    def _bind_profile(self, db, *, insert):
        version = self._profile.schema_version
        row = db.execute("SELECT map FROM profiles WHERE version=?", (version,)).fetchone()
        if row is not None and row["map"] != self._profile_map:
            raise StoreError("profile_version_rebound")
        if row is None and insert:
            db.execute("INSERT INTO profiles VALUES (?,?)", (version, self._profile_map))

    def record(self, fact):
        if self._profile is None:
            raise StoreError("writer_profile_required")
        # Validate even facts that would otherwise be suppressed as stale or unchanged.
        mid = uuid4()
        make_message(fact, self.agent_code, 1, mid, self._profile)
        entity = (fact.pickup_point_code, fact.report_date)
        values = (fact.issued_packages, fact.direct_flow, fact.return_flow)
        with self._write() as db:
            home=self._home(db)
            if home is not None and fact.pickup_point_code != home:
                raise StoreError("kpi_subject_not_installation_home")
            self._bind_profile(db, insert=True)
            row = db.execute("""SELECT l.observed_at, l.revision, f.issued, f.direct, f.returned
                FROM latest l JOIN facts f USING(pvz,day,revision) WHERE l.pvz=? AND l.day=?""", entity).fetchone()
            rev = row["revision"] if row is not None else 0
            if row:
                if fact.observed_at < row["observed_at"]:
                    return RecordResult("stale", rev)
                if tuple(row)[2:] == values:
                    if fact.observed_at > row["observed_at"]:
                        db.execute("UPDATE latest SET observed_at=? WHERE pvz=? AND day=?",
                                   (fact.observed_at, *entity))
                    return RecordResult("unchanged", rev)
                if fact.observed_at == row["observed_at"]:
                    raise StoreError("observation_conflict")
            self._check_queue_limit(db)
            message = make_message(fact, self.agent_code, rev + 1, mid, self._profile)
            version = self._profile.schema_version
            payload = canonical_bytes(message, {version: self._profile})
            now = time_ns() // 1_000_000
            db.execute("INSERT INTO facts VALUES (?,?,?,?,?,?,?)", (*entity, rev+1, fact.observed_at, *values))
            values = (str(mid), *entity, rev+1, version, payload, now, now)
            if self._verify(db) == 1:
                db.execute("""INSERT INTO outbox(message_id,pvz,day,revision,schema_version,payload,queued_at_ms,retry_at_ms)
                              VALUES (?,?,?,?,?,?,?,?)""", values)
            else:
                db.execute("""INSERT INTO outbox(stream,message_id,pvz,day,revision,schema_version,payload,queued_at_ms,retry_at_ms)
                              VALUES (?,?,?,?,?,?,?,?,?)""", (_KPI, *values))
            db.execute("""INSERT INTO latest VALUES (?,?,?,?) ON CONFLICT(pvz,day)
                          DO UPDATE SET observed_at=excluded.observed_at, revision=excluded.revision""",
                       (*entity, fact.observed_at, rev+1))
            return RecordResult("recorded", rev+1, str(mid))

    def defer_delivery(self, until_ms):
        with self._write() as db:
            save_pause(db,(self._stream,),until_ms)

    def claim(self, now_ms, limit, lease_ms, max_bytes=1024*1024):
        _integer(now_ms)
        _integer(limit, 1, 1000)
        _integer(lease_ms, 1, _MAX_INT-now_ms)
        _integer(max_bytes, 1)
        with self._write() as db:
            _, values = self._scope(db)
            layout = queue.Layout.KPI_STREAM if values else queue.Layout.KPI_LEGACY
            return queue.claim(db,layout,values,now_ms,limit,lease_ms,max_bytes,pause_scope=(self._stream,))

    def settle(self, message_id, lease_token, outcome, now_ms, *,
               receipt_id=None, retry_at_ms=None, error_code=None):
        _integer(now_ms)
        for token in (message_id, lease_token):
            if type(token) is not str or not _TOKEN.fullmatch(token):
                raise StoreError("invalid_queue_token")
        if outcome not in ("acked", "pending", "quarantined"):
            raise StoreError("invalid_settlement")
        if outcome == "acked":
            if type(receipt_id) is not str or not _TOKEN.fullmatch(receipt_id):
                raise StoreError("invalid_receipt")
        elif receipt_id is not None:
            raise StoreError("unexpected_receipt")
        if error_code is not None and (type(error_code) is not str or not _TOKEN.fullmatch(error_code)):
            raise StoreError("invalid_error_code")
        if retry_at_ms is not None:
            _integer(retry_at_ms, now_ms)
            if outcome != "pending":
                raise StoreError("unexpected_retry_time")
        with self._write() as db:
            _, values = self._scope(db)
            layout = queue.Layout.KPI_STREAM if values else queue.Layout.KPI_LEGACY
            return queue.settle(db,layout,values,message_id,lease_token,outcome,now_ms,
                                receipt_id=receipt_id,retry_at_ms=retry_at_ms,error_code=error_code)


def _check_integrity(db):
    if (db.execute("PRAGMA integrity_check").fetchone()[0] != "ok" or
            db.execute("PRAGMA foreign_key_check").fetchone() is not None):
        raise StoreError("sqlite_integrity_failure")


def migrate_camera_schema(store, backup_path):
    """Explicit offline upgrade of a quiesced local copy; backup must be new.

    Returns False on an already valid v2 before creating any backup.
    Never opens or migrates unknown SQLite files.
    """
    if type(store) is not KPIStore:
        raise StoreError("kpi_store_required")
    backup = _absolute(backup_path)
    if backup == store.path or backup.parent != store.root or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]*\.sqlite", backup.name) or backup.is_reserved():
        raise StoreError("invalid_backup_location")
    with store._write() as db:
        if store._verify(db) >= 2:
            _check_integrity(db)
            return False
        _check_integrity(db)
        for suffix in ("", "-wal", "-shm", "-journal"):
            if _safe_path(backup.with_name(backup.name + suffix), missing_ok=True):
                raise StoreError("backup_already_exists")
        fd = os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        # A separate read connection snapshots the last commit while the writer
        # keeps its RESERVED lock, excluding intervening writes.
        with closing(store._connect(read_only=True)) as source, closing(sqlite3.connect(backup)) as target:
            source.backup(target)
            with closing(sqlite3.connect(":memory:")) as restored:
                target.backup(restored)
                _check_integrity(restored)
                if store._verify(restored) != 1:
                    raise StoreError("backup_verification_failed")
                if any(tuple(row) != tuple(mirror) for name in ("binding","profiles","facts","latest","outbox")
                       for row, mirror in zip_longest(
                           db.execute(f"SELECT * FROM {name} ORDER BY rowid"),
                           restored.execute(f"SELECT * FROM {name} ORDER BY rowid"), fillvalue=())):
                    raise StoreError("backup_verification_failed")
        _replace_outbox(db)
        _check_integrity(db)
        db.execute("PRAGMA user_version=2")
        return True


def _replace_outbox(db):
    for statement in (*_V2_CAMERA, _V2_OUTBOX):
        db.execute(statement)
    db.execute(f"INSERT INTO outbox_v2(stream,{_KPI_COLUMNS}) SELECT ?,{_KPI_COLUMNS} FROM outbox", (_KPI,))
    for left, right in (("outbox", "outbox_v2"), ("outbox_v2", "outbox")):
        if db.execute(f"SELECT {_KPI_COLUMNS} FROM {left} EXCEPT SELECT {_KPI_COLUMNS} FROM {right}").fetchone():
            raise StoreError("kpi_queue_verification_failed")
    db.execute("DROP TABLE outbox")
    db.execute("ALTER TABLE outbox_v2 RENAME TO outbox")
    for statement in _V2_INDEXES:
        db.execute(statement)
