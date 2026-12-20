"""Independent, bounded technical opening evidence; never infers a shift."""
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from queue import Empty, Queue
import os
import re
import sqlite3
import stat
from threading import Thread
from zoneinfo import ZoneInfo

from . import contract as c
from ..cameras.camera_paths import unv_path_builder, xiaomi_path_builder
from ..system.health_store import HealthStore

PROVIDER="Microsoft-Windows-Power-Troubleshooter"
FIELDS=("localDate","boot","wake","firstFile")
STATES={
    "boot":{"observed","unknown","timeout","stale"},
    "wake":{"observed","unknown","timeout","missing"},
    "firstFile":{"observed","unknown","timeout","missing"},
}
UNV=re.compile(r"([0-9]{2})-([0-9]{2})-([0-9]{2})\.jpg")
XIAOMI=re.compile(r"[^/\\]*_([0-9]{10})\.mp4")


def zone(value):
    if re.fullmatch(r"[+-][0-9]{2}:[0-9]{2}",value):
        hours,minutes=map(int,value[1:].split(":"))
        if minutes>59 or hours*60+minutes>840:
            raise ValueError("invalid explicit offset")
        return timezone(timedelta(minutes=(hours*60+minutes)*(1 if value[0]=="+" else -1)))
    return ZoneInfo(value)


def clock_time(value):
    if not re.fullmatch(r"[0-9]{2}:[0-9]{2}",value):
        raise ValueError("invalid opening clock time")
    return time.fromisoformat(value)


def evidence(status, at=None, **extra):
    return {"status":status,"at":at,**extra}


def validate_reading(reason, reading):
    from datetime import date
    if type(reading["localDate"]) is not str or date.fromisoformat(reading["localDate"]).isoformat()!=reading["localDate"]:
        raise ValueError("invalid opening date")
    complete=True
    for field in ("boot","wake","firstFile"):
        item=reading[field]
        extra="sampledAt" if field=="boot" else "family" if field=="firstFile" else "provider"
        if (type(item) is not dict or set(item)!={"status","at",extra}
                or type(item["status"]) is not str or item["status"] not in STATES[field]):
            raise ValueError("invalid opening evidence")
        if item["status"]=="observed":
            c.millis(item["at"])
        elif item["at"] is not None:
            raise ValueError("non-observed evidence has time")
        if field=="boot":
            mark=item[extra]
            if mark is not None:
                c.millis(mark)
            if item["status"]=="observed" and (mark is None or item["at"]>mark):
                raise ValueError("invalid boot provenance")
            if item["status"]=="stale" and mark is None:
                raise ValueError("missing stale sample provenance")
        else:
            exp=(PROVIDER,) if field=="wake" else ("unv","xiaomi")
            if (item[extra] not in exp if item["status"]=="observed" else item[extra] is not None):
                raise ValueError("invalid evidence provenance")
        complete=complete and item["status"]=="observed"
    if reason!=("observed" if complete else "partial"):
        raise ValueError("invalid opening summary")


def validate_envelope(doc, reading):
    for timestamp in (reading["boot"]["sampledAt"], *(reading[k]["at"] for k in STATES)):
        if timestamp is not None and timestamp>doc["observedAt"]:
            raise ValueError("future opening evidence")


OPENING=c.Stream("opening_evidence","/operations/opening/ingest",FIELDS,validate_reading,validate_envelope)


def boot(db, mode, pvz, scope, host, now, max_age_ms):
    if not db.exists():
        return evidence("unknown",sampledAt=None)
    # HealthStore verifies exact app ID, schema and mode/PVZ/agent/point/host;
    # neither constructor nor read-only query creates or updates source files.
    try:
        src=HealthStore(db,root=db.parent,mode=mode,pvz=pvz,agent=scope["agent"],
                        point=scope["point"],device=host)
        with src._connect(read=True) as conn:
            src._verify(conn)
            row=conn.execute("SELECT observed,reading FROM latest").fetchone()
    except sqlite3.OperationalError as exc:
        if (getattr(exc,"sqlite_errorcode",None) in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED)
                or ("locked" in str(exc).lower() or "busy" in str(exc).lower())):
            return evidence("timeout",sampledAt=None)
        raise
    if not row:
        return evidence("unknown",sampledAt=None)
    sampled=row["observed"]
    age=c.millis(c.stamp(now))-c.millis(sampled)
    if age<0:
        return evidence("unknown",sampledAt=None)
    if age>max_age_ms:
        return evidence("stale",sampledAt=sampled)
    reason,data=c.strict_json(row["reading"])
    if reason=="timeout":
        return evidence("timeout",sampledAt=sampled)
    at=data.get("bootAt")
    if at is None or c.millis(at)>c.millis(sampled):
        return evidence("unknown",sampledAt=sampled)
    return evidence("observed",at,sampledAt=sampled)


def _civil(day, clock, tz):
    naive=datetime.combine(day,clock)
    first,second=(naive.replace(tzinfo=tz,fold=i) for i in (0,1))
    # Do not silently assign a zone/fold to nonexistent or ambiguous civil time.
    if first.utcoffset()!=second.utcoffset() or first.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None)!=naive:
        raise ValueError("ambiguous civil archive time")
    return first


def _safe_directory(path):
    for ancestor in (*reversed(path.parents),path):
        info=ancestor.lstat()
        if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
                or getattr(info,"st_file_attributes",0)&getattr(stat,"FILE_ATTRIBUTE_REPARSE_POINT",0)):
            raise ValueError("archive link or non-directory")


def first_file(archives, now, tz, start, end, *, cap=4096):
    day=now.astimezone(tz).date()
    lower,upper=_civil(day,start,tz),_civil(day,end,tz)
    if not lower<upper:
        raise ValueError("day-crossing opening window unsupported")
    earliest=None
    seen=0
    try:
        for family,path,uid in archives:
            _safe_directory(path)
            builder=unv_path_builder if family=="unv" else xiaomi_path_builder
            for hour in range(start.hour,end.hour+1):
                bucket=builder(path,uid,datetime.combine(day,time(hour)))
                try:
                    _safe_directory(bucket)
                except FileNotFoundError:
                    continue
                with os.scandir(bucket) as files:
                    for entry in files:
                        seen+=1
                        if seen>cap:
                            return evidence("timeout",family=None)
                        if not entry.is_file(follow_symlinks=False):
                            continue
                        info=entry.stat(follow_symlinks=False)
                        if info.st_nlink!=1 or getattr(info,"st_file_attributes",0)&getattr(stat,"FILE_ATTRIBUTE_REPARSE_POINT",0):
                            continue
                        modified=datetime.fromtimestamp(info.st_mtime,timezone.utc)
                        if modified.astimezone(tz).date()!=day or modified>now:
                            continue
                        match=(UNV if family=="unv" else XIAOMI).fullmatch(entry.name)
                        if not match:
                            continue
                        try:
                            at=(_civil(day,time(*(int(x) for x in match.groups())),tz) if family=="unv"
                                else datetime.fromtimestamp(int(match[1]),timezone.utc))
                        except (ValueError,OverflowError,OSError):
                            continue
                        if lower<=at<upper and at<=now and at.astimezone(tz).date()==day:
                            candidate=(at.astimezone(timezone.utc),family)
                            if earliest is None or candidate<earliest:
                                earliest=candidate
    except (OSError,ValueError):
        return evidence("unknown",family=None)
    if earliest is None:
        return evidence("missing" if now>=upper else "unknown",family=None)
    return evidence("observed",c.stamp(earliest[0]),family=earliest[1])


def bounded(fn, seconds, **provenance):
    box=Queue(1)
    def worker():
        try:
            box.put(fn())
        except Exception as exc:
            box.put(exc)
    Thread(target=worker,daemon=True).start()
    try:
        result=box.get(timeout=seconds)
    except Empty:
        return evidence("timeout",**provenance)
    if isinstance(result,Exception):
        raise result
    return result


def wake(items, now, tz):
    if type(items) is not list:
        raise ValueError("invalid wake list")
    today=now.astimezone(tz).date()
    at=[]
    for event in items:
        if type(event) is not dict:
            raise ValueError("invalid wake event")
        if event.get("provider")!=PROVIDER or type(event.get("id")) is not int or event["id"]!=1:
            continue
        if type(event.get("at")) is not str:
            raise ValueError("invalid wake event time")
        when=datetime.fromisoformat(event["at"])
        if when.utcoffset() is None:
            raise ValueError("naive wake")
        if when.astimezone(tz).date()==today and when<=now:
            at.append(when.astimezone(timezone.utc))
    return evidence("observed",c.stamp(max(at)),provider=PROVIDER) if at else evidence("missing",provider=None)
