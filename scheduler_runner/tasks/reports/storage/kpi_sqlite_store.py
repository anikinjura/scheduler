"""One local SQLite database for daily KPI; trusted, dedicated local directory."""
from contextlib import closing
import re
from time import time_ns
from uuid import uuid4

# Re-exported names keep the previous callers of this KPI-only module working.
from ....agent.storage import shared_schema as schema
from ....agent.storage.shared_sqlite import (
    _APPLICATION,
    _MAX_INT,
    _TOKEN,
    RecordResult,
    SharedSQLiteStore,
    StoreError,
    _integer,
)
from ....agent.storage.sqlite_backup import backup_and_verify
from ....agent.storage.sqlite_checks import (
    check_integrity as _check_integrity,
    absolute_path as _absolute,
    safe_path as _safe_path,
)

from scheduler_runner.agent.identity import Installation

from ..kpi_contract import canonical_bytes, canonical_profile_bytes, make_message

_SCHEMA_VERSION = 1
_KPI = "pvz_daily_kpi"
_CAMERA = "technical_state"
_BACKUP_TABLES = ("binding", "profiles", "facts", "latest", "outbox")
_KPI_COLUMNS = ("message_id,pvz,day,revision,schema_version,payload,queued_at_ms,retry_at_ms,"
                "attempts,state,lease_token,lease_until_ms,receipt_id,acked_at_ms,last_error_code")


class KPIStore(SharedSQLiteStore):
    """profile=None only opens an existing queue, and disables record()."""

    _stream = _KPI

    def __init__(self, db_path, *, state_root, mode, agent_code, profile=None,
                 busy_timeout_ms=1000, queue_limit=10_000, home_point=None):
        self._home_point = home_point
        super().__init__(db_path, state_root=state_root, mode=mode, agent_code=agent_code,
                         profile=profile, busy_timeout_ms=busy_timeout_ms, queue_limit=queue_limit)

    @property
    def owns_schema(self):
        """Only the file handle and the original bootstrap writer may migrate."""
        return type(self) is KPIStore

    def _profile_map_for(self, profile):
        return canonical_profile_bytes(profile)

    def _installation_for(self, mode, agent_code):
        return None if self._home_point is None else Installation(mode, agent_code, self._home_point)

    def _initialize(self):
        with closing(self._connect(initialize=True)) as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise StoreError("wal_unavailable")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            try:
                for statement in schema.V1_KPI:
                    db.execute(statement)
                db.execute("INSERT INTO binding VALUES (1,?,?)", (self.mode, self.agent_code))
                if self.installation is not None:
                    db.execute(schema.V1_HOME)
                    db.execute("INSERT INTO installation_home VALUES (1,?)",(self.installation.home_point,))

                db.execute(f"PRAGMA application_id={self._application}")
                db.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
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
        # The helper's separate read connection snapshots the last commit while
        # this writer keeps its RESERVED lock, excluding intervening writes.
        backup_and_verify(backup, db, reader=lambda: store._connect(read_only=True),
                          expected_version=1, read_version=store._verify,
                          tables=_BACKUP_TABLES, error=StoreError,
                          exists_code="backup_already_exists",
                          version_code="backup_verification_failed",
                          data_code="backup_verification_failed")
        _replace_outbox(db)
        _check_integrity(db)
        db.execute("PRAGMA user_version=2")
        return True


def _replace_outbox(db):
    for statement in (*schema.V2_CAMERA, schema.V2_OUTBOX):
        db.execute(statement)
    db.execute(f"INSERT INTO outbox_v2(stream,{_KPI_COLUMNS}) SELECT ?,{_KPI_COLUMNS} FROM outbox", (_KPI,))
    for left, right in (("outbox", "outbox_v2"), ("outbox_v2", "outbox")):
        if db.execute(f"SELECT {_KPI_COLUMNS} FROM {left} EXCEPT SELECT {_KPI_COLUMNS} FROM {right}").fetchone():
            raise StoreError("kpi_queue_verification_failed")
    db.execute("DROP TABLE outbox")
    db.execute("ALTER TABLE outbox_v2 RENAME TO outbox")
    for statement in schema.V2_INDEXES:
        db.execute(statement)
