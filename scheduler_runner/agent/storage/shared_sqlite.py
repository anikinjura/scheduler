"""Neutral ownership of one marked agent SQLite file shared by domain stores."""
from contextlib import contextmanager, closing
from dataclasses import dataclass
import os
from pathlib import Path
import re
import sqlite3

from . import outbox as queue
from .sqlite_checks import (
    StoreError,
    absolute_path as _absolute,
    safe_path as _safe_path,
)
from ...utils.delivery.pause import save_pause

from ..identity import CODE

_APPLICATION = {"test": 0x4B504954, "production": 0x4B504950}  # KPIT/KPIP
_MAX_INT = (1 << 63) - 1
_CHECKOUT = Path(__file__).resolve().parents[3]
_TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\.sqlite")
_FILE_VERSIONS = (1, 2, 3, 4, 5)
_STREAM_VERSIONS = {None: _FILE_VERSIONS, "pvz_daily_kpi": _FILE_VERSIONS, "technical_state": (2, 3, 4, 5),
                    "edge_capture_diagnostics": (4, 5)}


@dataclass(frozen=True)
class RecordResult:
    status: str
    revision: int
    message_id: str | None = None


def _integer(value, minimum=0, maximum=_MAX_INT):
    if type(value) is not int or not minimum <= value <= maximum:
        raise StoreError("invalid_integer")


class SharedSQLiteStore:
    """Connection, binding, transaction and scoped queue over one agent file.

    Subclasses own their DDL, records and profile binding; this class never
    writes domain tables except through the hooks they override.
    """

    _stream = None
    before_claim = None  # optional scope guard under the same BEGIN IMMEDIATE

    def __init__(self, db_path, *, state_root, mode, agent_code, profile=None,
                 busy_timeout_ms=1000, queue_limit=10_000):
        if (type(mode) is not str or mode not in _APPLICATION
                or not isinstance(agent_code, str) or not CODE.fullmatch(agent_code)):
            raise StoreError("invalid_storage_binding")
        _integer(busy_timeout_ms, 1, 10_000)
        _integer(queue_limit, 1)
        # A file-only handle may open existing versions, never bootstrap or lease.
        if self._stream is None and profile is not None:
            raise StoreError("invalid_storage_binding")
        self._profile = profile
        self._profile_map = None if profile is None else self._profile_map_for(profile)
        self.installation = self._installation_for(mode, agent_code)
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

    @property
    def owns_schema(self):
        """Only the file handle and the original bootstrap writer may migrate."""
        return type(self) is SharedSQLiteStore

    def _profile_map_for(self, profile):
        return None

    def _installation_for(self, mode, agent_code):
        return None

    def _initialize(self):
        raise NotImplementedError

    def _bind_profile(self, db, *, insert):
        pass

    @staticmethod
    def validate_location(db_path, *, state_root):
        """Read-only preflight; actual opens repeat validation."""
        root, path = _absolute(state_root), _absolute(db_path)
        # One file immediately under the dedicated root; reject DOS aliases/ADS.
        if (path.parent != root or not _NAME.fullmatch(path.name)
                or path.is_reserved() or root == _CHECKOUT or _CHECKOUT in root.parents):
            raise StoreError("invalid_storage_location")
        SharedSQLiteStore._validate_paths(root, path)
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

    def _verify(self, db):
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if (db.execute("PRAGMA application_id").fetchone()[0] != self._application or
                version not in _STREAM_VERSIONS.get(self._stream, ())):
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
        if self._stream is None:
            raise StoreError("missing_queue_scope")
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

    def defer_delivery(self, until_ms):
        if self._stream is None:
            raise StoreError("missing_queue_scope")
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
            if self.before_claim is not None:
                self.before_claim(db)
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
