"""Non-publishing SQLite model for confirmed synthetic giveouts. Python 3.10+."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import re
import sqlite3

SOURCE = "synthetic-giveout-fixture"
SOURCE_VERIFIED = False
PUBLICATION_ENABLED = False
METRIC = "completed_giveout_count"
RULE = 1
COVERAGE = ("unknown", "partial", "complete")
LAB_ID = re.compile(r"lab-[a-z0-9][a-z0-9-]{0,62}")

SCHEMA = """
CREATE TABLE IF NOT EXISTS kpi_lab_fact (
  point TEXT NOT NULL, fact_id TEXT NOT NULL, revision INTEGER NOT NULL,
  at_utc TEXT NOT NULL, cancelled INTEGER NOT NULL,
  PRIMARY KEY(point,fact_id,revision)
);
CREATE TABLE IF NOT EXISTS kpi_lab_window (
  point TEXT NOT NULL, metric TEXT NOT NULL, rule INTEGER NOT NULL, kind TEXT NOT NULL,
  start_utc TEXT NOT NULL, end_utc TEXT NOT NULL, revision INTEGER NOT NULL,
  status TEXT NOT NULL, observed_count INTEGER, final_count INTEGER,
  PRIMARY KEY(point,metric,rule,kind,start_utc,end_utc,revision)
);
"""


class Rejected(ValueError):
    pass


def publication_gate():
    # Deliberately offers no switch, config flag, publisher or outbox API.
    return {"enabled": False, "source_verified": False, "reason": "authoritative source not verified"}


def prepare(db: sqlite3.Connection):
    if db.in_transaction:
        raise RuntimeError("idle writer required")
    db.executescript(SCHEMA)


@contextmanager
def _write(db):
    if db.in_transaction:
        raise RuntimeError("idle writer required")
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def _lab_id(x):
    return isinstance(x,str) and LAB_ID.fullmatch(x)


def _utc(t):
    if not isinstance(t,datetime) or t.utcoffset() is None:
        raise Rejected("timezone-aware time required")
    return t.astimezone(timezone.utc)


def _iso(t):
    return _utc(t).isoformat(timespec="microseconds")


def record_fact(db, *, source, point, profile, fact_id, revision, at, cancelled=False):
    """Accept only fixture facts; profile is transport metadata, not operation identity."""
    if source != SOURCE or not all(_lab_id(x) for x in (point,profile,fact_id)):
        raise Rejected("only explicit synthetic input is admitted")
    if type(revision) is not int or not 1 <= revision <= 2**31-1 or type(cancelled) is not bool:
        raise Rejected("invalid revision or cancellation")
    new = (_iso(at), int(cancelled))
    with _write(db):
        old = db.execute("SELECT at_utc,cancelled FROM kpi_lab_fact WHERE point=? AND fact_id=? AND revision=?",
                         (point,fact_id,revision)).fetchone()
        if old is not None:
            if tuple(old) != new:
                raise Rejected("fact key/revision content conflict")
            return False
        db.execute("INSERT INTO kpi_lab_fact VALUES (?,?,?,?,?)",(point,fact_id,revision,*new))
    return True


def fixture_page_coverage(*, expected_pages, seen_pages, attested_complete):
    """Only for simulator page markers, not proof about a live Ozon report."""
    if type(attested_complete) is not bool or type(expected_pages) is not int or expected_pages < 1:
        raise Rejected("invalid fixture pagination")
    seen = tuple(seen_pages)
    if any(type(n) is not int or not 0 <= n < expected_pages for n in seen):
        raise Rejected("invalid fixture page")
    if not seen:
        return "unknown"
    if attested_complete and len(set(seen)) == expected_pages:
        return "complete"
    return "partial"


def _snapshot(db,point,kind,start,end,status,count):
    key = (point,METRIC,RULE,kind,_iso(start),_iso(end))
    old = db.execute("""SELECT revision,status,observed_count,final_count
                        FROM kpi_lab_window WHERE point=? AND metric=? AND rule=? AND kind=?
                        AND start_utc=? AND end_utc=? ORDER BY revision DESC LIMIT 1""",key).fetchone()
    values = (status,None if status=="unknown" else count,count if status=="complete" else None)
    if old is not None and tuple(old[1:]) == values:
        revision = old[0]
    else:
        revision = 1 if old is None else old[0]+1
        db.execute("INSERT INTO kpi_lab_window VALUES (?,?,?,?,?,?,?,?,?,?)",(*key,revision,*values))
    return dict(zip(("point","metric","rule","kind","startUtc","endUtc","revision","coverage",
                     "observedCount","finalCount"),(*key,revision,*values)))


def project_shift(db, *, point, start, end, coverage):
    """One local result, 30-minute bins + separate shift. All window revisions commit together.

    coverage is a mapping of exact aware window starts to explicit fixture status; absent = unknown.
    Supply bounds in the PVZ clock/offset for the fixture. The UTC representation is canonical.
    """
    if not _lab_id(point):
        raise Rejected("only synthetic points admitted")
    for t in (start,end):
        _utc(t)
        if t.minute not in (0,30) or t.second or t.microsecond:
            raise Rejected("shift bounds must align to local half hours")
    low, high = map(_utc,(start,end))
    step = timedelta(minutes=30)
    bins, rem = divmod(high-low,step)
    if rem or not 1 <= bins <= 48:
        raise Rejected("invalid shift duration")
    starts = [low + i*step for i in range(bins)]
    coverage = {_utc(k):v for k,v in coverage.items()}
    if any(k not in starts or v not in COVERAGE for k,v in coverage.items()):
        raise Rejected("unknown fixture interval or coverage state")
    statuses = [coverage.get(k,"unknown") for k in starts]
    with _write(db):
        current = db.execute("""SELECT f.at_utc FROM kpi_lab_fact f
            WHERE f.point=? AND f.at_utc>=? AND f.at_utc<? AND f.cancelled=0
            AND NOT EXISTS (SELECT 1 FROM kpi_lab_fact later
                            WHERE later.point=f.point AND later.fact_id=f.fact_id
                            AND later.revision>f.revision)""", (point,_iso(low),_iso(high)))
        counts = [0]*bins
        for (t,) in current:
            bucket = (datetime.fromisoformat(t)-low)//step
            counts[bucket] += 1
        rows = [_snapshot(db,point,"half-hour",k,k+step,s,n)
                for k,s,n in zip(starts,statuses,counts)]
        total_status = ("complete" if all(s=="complete" for s in statuses)
                        else "unknown" if all(s=="unknown" for s in statuses) else "partial")
        total = sum(n for s,n in zip(statuses,counts) if s != "unknown")
        return {"windows":rows, "shift":_snapshot(db,point,"shift",low,high,total_status,total)}


class ProjectionFixture:
    """In-memory replay oracle only. No transport, publisher, or real consumer."""
    def __init__(self):
        self.rows = {}

    def apply(self, row):
        key = tuple(row[k] for k in ("point","metric","rule","kind","startUtc","endUtc"))
        old = self.rows.get(key)
        if old is not None:
            if old["revision"] > row["revision"]:
                return "stale"
            if old["revision"] == row["revision"]:
                if old != row:
                    raise Rejected("window revision content conflict")
                return "duplicate"
        self.rows[key] = dict(row)
        return "applied"
