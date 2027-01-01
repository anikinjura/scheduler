"""Read-only, offline preview for explicitly selected, quiescent agent queues."""
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sqlite3
import stat
import time

from ...tasks.operations import contract as c
from .ack_marks import MAX_MS, TABLE

COMMON_APPS = {"test": 0x4B504954, "production": 0x4B504950}
OPS_V1, HEALTH_V1 = 0x50565A4F, 0x50565A48
COMMON = {"pvz_daily_kpi": (1, 2, 3, 4, 5), "technical_state": (2, 3, 4, 5),
          "edge_capture_diagnostics": (4, 5)}
OPERATIONS = {"cloud_archive_status","opening_evidence","copy_result","cleanup_result","update_result"}
STREAM = "agent_delivery_status"
FIELDS = ("queueStream","status","reason","pending","leased","quarantined","oldestWaitingMs","lastAckAt","ackStatus")
DRAFT = c.Stream(STREAM, "", FIELDS, None)
SQLITE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,100}\.sqlite", re.ASCII)


@dataclass(frozen=True)
class Scope:
    family: str
    stream: str
    mode: str
    agent: str
    pvz: str = ""
    point: str = ""
    device: str = ""
    edge_profile: str = ""


class StatusError(ValueError):
    """Fixed diagnostic reason, safe to map to preview."""

    def __init__(self, status, reason):
        super().__init__(reason)
        self.status, self.reason = status, reason


def _fingerprint(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size,
            info.st_ctime_ns, info.st_mtime_ns)


def _entry(path, *, directory=False):
    info=path.lstat()
    right_type=stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink==1
    if not right_type or getattr(info,"st_file_attributes",0)&0x400:
        raise StatusError("unavailable","unsafe_location")
    return info


def _snapshot(root, path):
    for parent in (*reversed(root.parents), root):
        _entry(parent,directory=True)
    for suffix in ("-wal","-shm","-journal"):
        try:
            path.with_name(path.name+suffix).lstat()
        except FileNotFoundError:
            continue
        raise StatusError("unavailable","active_or_uncheckpointed")
    try:
        return _fingerprint(_entry(path))
    except FileNotFoundError:
        raise StatusError("missing","queue_not_found") from None


def _check_path(root, path):
    if (not root.is_absolute() or ".." in root.parts or path.parent!=root or
            not SQLITE_NAME.fullmatch(path.name) or path.is_reserved() or root.anchor.startswith(("//","\\"))):
        raise StatusError("unavailable","unsafe_location")


def _table(db, name):
    return db.execute("SELECT type FROM sqlite_schema WHERE name=?", (name,)).fetchone() == ("table",)


def _shape(db, scope):
    app=db.execute("PRAGMA application_id").fetchone()[0]
    version=db.execute("PRAGMA user_version").fetchone()[0]
    if scope.family=="common":
        if app in COMMON_APPS.values() and app!=COMMON_APPS.get(scope.mode):
            raise StatusError("unknown","binding_mismatch")
        if app!=COMMON_APPS[scope.mode] or version not in COMMON[scope.stream]:
            raise StatusError("unknown","unsupported_schema")
        expected=(1,scope.mode,scope.agent)
        query="SELECT id,mode,agent_code FROM binding LIMIT 2"
        where, values=("stream=?",(scope.stream,)) if version>=2 else ("1=1",())
        return expected,query,where,values,"queued_at_ms","acked_at_ms"
    if scope.family=="operations" and app==OPS_V1 and version==1:
        expected=(scope.mode,scope.pvz,scope.agent,scope.point)
        return (expected,"SELECT mode,pvz,agent,point FROM binding LIMIT 2","stream=? AND device=?",
                (scope.stream,scope.device),"queued",None)
    if scope.family=="health" and app==HEALTH_V1 and version==1:
        expected=(scope.mode,scope.pvz,scope.agent,scope.point,scope.device)
        return expected,"SELECT mode,pvz,agent,point,device FROM binding LIMIT 2","1=1",(),"queued",None
    raise StatusError("unknown","unsupported_schema")


def _ack_mark(db, scope):
    if not _table(db,TABLE):
        return None
    key=(scope.stream, scope.device) if scope.family=="operations" else ("windows_health","")
    found=db.execute(f"SELECT last_ack_ms FROM {TABLE} WHERE stream=? AND device=? LIMIT 2",key).fetchall()
    if not found:
        return None
    if len(found)!=1 or not _is_ms(found[0][0]):
        raise StatusError("unknown","invalid_ack_metadata")
    return found[0][0]


def _is_ms(number):
    return type(number) is int and 0<=number<=MAX_MS


def _stamp(timestamp):
    start=datetime(1970,1,1,tzinfo=timezone.utc)
    return c.stamp(start+timedelta(milliseconds=timestamp))


def _read(db, scope, now_ms):
    expected, query, where, values, queued, ack_column=_shape(db,scope)
    if not _table(db,"binding") or not _table(db,"outbox"):
        raise StatusError("unknown","unsupported_schema")
    if db.execute(query).fetchall()!=[expected]:
        raise StatusError("unknown","binding_mismatch")
    if scope.family == "common" and scope.pvz:
        if (not _table(db, "installation_home") or
                db.execute("SELECT id,point FROM installation_home LIMIT 2").fetchall() != [(1, scope.pvz)]):
            raise StatusError("unknown", "binding_mismatch")
        if scope.stream == "edge_capture_diagnostics":
            if (db.execute("PRAGMA user_version").fetchone()[0] != 5 or
                    not _table(db, "edge_binding") or
                    db.execute("SELECT id,point,profile FROM edge_binding LIMIT 2").fetchall()
                    != [(1, scope.point, scope.edge_profile)]):
                raise StatusError("unknown", "binding_mismatch")
    # Read only queue metadata, not payload, receipt IDs, lease tokens or errors.
    # An expired but not yet reclaimed lease remains a stored leased row.
    p, l, quarantined, oldest, acks, invalid, invalid_states = db.execute(f"""SELECT
        count(CASE WHEN state='pending' THEN 1 END),
        count(CASE WHEN state='leased' THEN 1 END),
        count(CASE WHEN state='quarantined' THEN 1 END),
        min(CASE WHEN state IN ('pending','leased') THEN {queued} END),
        count(CASE WHEN state='acked' THEN 1 END),
        count(CASE WHEN state IN ('pending','leased') AND
             (typeof({queued})!='integer' OR {queued}<0 OR {queued}>?) THEN 1 END),
        count(CASE WHEN state IS NULL OR state NOT IN ('pending','leased','acked','quarantined') THEN 1 END)
        FROM outbox WHERE {where}""",(MAX_MS,*values)).fetchone()
    if invalid or invalid_states or (p+l and not _is_ms(oldest)):
        raise StatusError("unknown","invalid_queue_metadata")
    if ack_column:
        mark, bad=db.execute(f"""SELECT max({ack_column}),count(CASE
          WHEN typeof({ack_column})!='integer' OR {ack_column}<0 OR {ack_column}>? THEN 1 END)
          FROM outbox WHERE ({where}) AND state='acked'""",(MAX_MS,*values)).fetchone()
        if bad:
            raise StatusError("unknown","invalid_ack_metadata")
    else:
        mark=_ack_mark(db,scope)
    wait = now_ms-oldest if oldest is not None else None
    future = wait is not None and wait < 0
    return dict(queueStream=scope.stream,status="waiting" if p+l else "empty",
                reason="queue_clock_ahead" if future else "snapshot",
                pending=p,leased=l,quarantined=quarantined,oldestWaitingMs=None if future else wait,
                lastAckAt=_stamp(mark) if mark is not None else None,
                ackStatus="known" if mark is not None else "unknown" if acks else "none")


def inspect(root, path, scope, *, now_ms):
    """Probe an already-validated explicit scope; result contains only bounded metrics."""
    root, path = Path(root), Path(path)
    try:
        _check_path(root,path)
        initial=_snapshot(root,path)
        with path.open("rb") as file:
            header=file.read(72)
        if not header.startswith(b"SQLite format 3\0") or len(header)!=72:
            raise StatusError("unknown","not_sqlite")
        if not _is_ms(now_ms):
            raise StatusError("unknown","invalid_clock")
        # No SQLite locking, journal or shm side effects. Stable files only.
        limit=time.monotonic()+1
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True,timeout=0)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.set_progress_handler(lambda: int(time.monotonic()>limit),1000)
            result=_read(db,scope,now_ms)
        try:
            current=_snapshot(root,path)
        except StatusError as exc:
            if exc.status!="missing":
                raise
            raise StatusError("unavailable","source_changed") from None
        if initial!=current:
            raise StatusError("unavailable","source_changed")
        return result
    except StatusError as exc:
        status,reason=exc.status,exc.reason
    except (OSError,sqlite3.OperationalError) as exc:
        code=getattr(exc,"sqlite_errorcode",None)
        status,reason=(("unknown","unsupported_schema") if code==sqlite3.SQLITE_ERROR else
                       ("unavailable","read_failed_or_busy"))
    except sqlite3.DatabaseError:
        status,reason="unknown","unrecognized_database"
    return dict(queueStream=scope.stream,status=status,reason=reason,pending=None,leased=None,
                quarantined=None,oldestWaitingMs=None,lastAckAt=None,ackStatus="unknown")


def preview(mapping, reading, now_ms):
    cfg=c.profile(DRAFT,mapping)
    return dict(schemaVersion=cfg["schemaVersion"],stream=STREAM,observedAt=_stamp(now_ms),
                payload={wire:reading[key] for key,wire in cfg["fields"].items()})
