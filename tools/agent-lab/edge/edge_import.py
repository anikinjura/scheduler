"""Offline v7/v8 Edge shift importer, Python 3.10+ stdlib, no outbox."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path

MOSCOW_EXPORT_OFFSET = timezone(timedelta(hours=3))  # mirrors the Edge export
MAX_BYTES = 16 * 1024 * 1024
MAX_EVENTS = 100_000
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
PROFILE = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
AT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z")
AREAS = {"приём возврата", "отчёт", "поиск", "выдача", "другая страница"}
UI = set("оценочная стоимость|к оплате|сканирование|состав заказа|примерка|подтверждение выдачи|сообщение о выдаче|отказ|возврат".split("|"))
FAMILIES = {"отказ", "приём возврата", "возврат", "выдача", "отправление"}
ACTIONS = set("confirm complete finish cancel validate scan barcode search check list detail info create accept prepare preview calculate reason price status available history resolve process init submit find start partial payment refund items products прочее".split())
KINDS = {
    "ui": set(),
    "control": set(),
    "http": {"method", "status", "completedAt"},
    "timing": {"durationMs", "encodedBytes", "decodedBytes", "status"},
}
COMMON = set("at area signal kind page sequence visible tab".split())

SCHEMA = """
CREATE TABLE IF NOT EXISTS edge_import_batch (
  profile TEXT NOT NULL, digest TEXT NOT NULL, version INTEGER NOT NULL,
  day TEXT, row_count INTEGER NOT NULL, inserted INTEGER NOT NULL,
  promoted INTEGER NOT NULL, PRIMARY KEY (profile, digest)
);
CREATE TABLE IF NOT EXISTS edge_observation (
  profile TEXT NOT NULL, page TEXT NOT NULL, seq INTEGER NOT NULL,
  event_id TEXT, observed_at TEXT NOT NULL, payload TEXT NOT NULL,
  PRIMARY KEY (profile, page, seq), UNIQUE (profile, event_id)
);
"""


class Rejected(ValueError):
    """Fixed-report rejection without echoing untrusted content."""


def prepare(db: sqlite3.Connection) -> None:
    """Call as a schema migration on an idle writer connection, never in a transaction."""
    if db.in_transaction:
        raise RuntimeError("schema initialization requires an idle connection")
    db.executescript(SCHEMA)


def _require(test, reason):
    if not test:
        raise Rejected(reason)


def _pairs(items):
    result = {}
    for key, value in items:
        _require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def _const(_):
    raise Rejected("non-finite JSON value")


def _uuid(value):
    return isinstance(value, str) and UUID.fullmatch(value)


def _number(value, low=0, high=2**53-1):
    return type(value) is int and low <= value <= high


def _timestamp(s):
    _require(isinstance(s, str) and AT.fullmatch(s), "invalid observation time")
    try:
        return datetime.fromisoformat(s[:-1] + "+00:00")
    except ValueError:
        raise Rejected("invalid observation time") from None


def _signal(kind, s):
    if not isinstance(s, str):
        return False
    if kind == "ui":
        return s == "нет известных подписей" or (1 <= len(s.split(" + ")) <= len(UI) and
                len(set(s.split(" + "))) == len(s.split(" + ")) and
                all(i in UI for i in s.split(" + ")))
    if kind == "control":
        return s in {"Диагностика остановлена", "Диагностика начата"}
    if s in {"Entity/full-info", "give_out/logV2"}:
        return True
    p = s.split("/")
    return len(p) in range(2, 6) and p[0] in FAMILIES and all(i in ACTIONS for i in p[1:])


def _row(e, version, day):
    _require(type(e) is dict, "invalid observation")
    kind = e.get("kind")
    _require(type(kind) is str and kind in KINDS, "unknown observation kind")
    _require(e.keys() == COMMON | KINDS[kind] | ({"eventId"} if version == 8 else set()),
             "missing or forbidden observation fields")
    t = _timestamp(e["at"])
    if day is not None:
        _require(t.astimezone(MOSCOW_EXPORT_OFFSET).date().isoformat() == day,
                 "daily export contains observation outside its day")
    _require(type(e["area"]) is str and e["area"] in AREAS and _signal(kind,e["signal"]),
             "unknown observation vocabulary")
    _require(_uuid(e["page"]) and _uuid(e["tab"]) and _number(e["sequence"],low=1) and
             type(e["visible"]) is bool, "invalid observation identity")
    if version == 8:
        _require(_uuid(e["eventId"]), "invalid event ID")
    if kind == "http":
        _require(e["method"] in ("GET","POST","PUT","PATCH","DELETE","other") and
                 (_number(e["status"],100,599) or e["status"] == "error") and
                 type(e["completedAt"]) in (int,float) and 0 <= e["completedAt"] <= 2**53-1,
                 "invalid HTTP metadata")
    if kind == "timing":
        _require(all(_number(e[k]) for k in ("durationMs","encodedBytes","decodedBytes")) and
                 (e["status"] is None or _number(e["status"],100,599)), "invalid timing metadata")
    return (e["page"], e["sequence"], e.get("eventId"), e["at"],
            json.dumps({k:v for k,v in e.items() if k != "eventId"},ensure_ascii=False,
                       separators=(",", ":"),sort_keys=True,allow_nan=False))


def _read(path):
    _require(path.suffix.lower() == ".json" and not path.is_symlink(),
             "only finalized regular JSON files are accepted")
    _require(stat.S_ISREG(path.stat().st_mode), "invalid file type")
    with path.open("rb") as stream:
        import os
        before = os.fstat(stream.fileno())
        _require(stat.S_ISREG(before.st_mode) and before.st_size <= MAX_BYTES, "invalid file type or size")
        raw = stream.read(MAX_BYTES + 1)
        after = os.fstat(stream.fileno())
    _require(len(raw) == before.st_size <= MAX_BYTES and
             (before.st_size,before.st_mtime_ns,before.st_ctime_ns) ==
             (after.st_size,after.st_mtime_ns,after.st_ctime_ns),
             "file changed during read")
    try:
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_const)
    except (UnicodeError, json.JSONDecodeError, RecursionError, ValueError) as e:
        if isinstance(e, Rejected):
            raise
        raise Rejected("invalid or incomplete JSON") from None
    _require(type(doc) is dict and doc.keys() in (
        {"version","stats","events"}, {"version","stats","events","day","timezone"}),
        "unknown export envelope")
    version = doc["version"]
    _require(type(version) is int and version in (7,8), "unsupported export version")
    day = doc.get("day")
    if "day" in doc:
        _require(isinstance(day,str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}",day) and
                 doc["timezone"] == "Europe/Moscow", "invalid daily metadata")
        _timestamp(day + "T00:00:00.000Z")
    _require(type(doc["stats"]) is dict and doc["stats"].keys() == {"http","transitions"} and
             all(type(doc["stats"][k]) is dict for k in ("http","transitions")),
             "invalid stats shape")
    # Stats are derived, never trusted or persisted. The import stream is observations only.
    _require(type(doc["events"]) is list and len(doc["events"]) <= MAX_EVENTS, "invalid event list")
    return hashlib.sha256(raw).hexdigest(), version, day, [_row(e,version,day) for e in doc["events"]]


def import_file(db: sqlite3.Connection, profile: str, path: Path) -> dict:
    """Import one finalized export using a locally configured profile, caller-provided idle writer."""
    _require(isinstance(profile,str) and PROFILE.fullmatch(profile), "invalid configured profile")
    if db.in_transaction:
        raise RuntimeError("import requires an idle writer connection")
    digest, version, day, rows = _read(Path(path))
    db.execute("BEGIN IMMEDIATE")
    try:
        known = db.execute("SELECT 1 FROM edge_import_batch WHERE profile=? AND digest=?",
                           (profile,digest)).fetchone()
        inserted = promoted = 0
        if not known:
            for page, seq, eid, at, payload in rows:
                old = db.execute("SELECT event_id,payload FROM edge_observation WHERE profile=? AND page=? AND seq=?",
                                 (profile,page,seq)).fetchone()
                if old:
                    _require(old[1] == payload and (eid is None or old[0] in (None,eid)),
                             "observation identity conflict; batch rejected")
                    if old[0] is None and eid is not None:
                        db.execute("UPDATE edge_observation SET event_id=? WHERE profile=? AND page=? AND seq=?",
                                   (eid,profile,page,seq))
                        promoted += 1
                else:
                    db.execute("INSERT INTO edge_observation VALUES (?,?,?,?,?,?)",
                               (profile,page,seq,eid,at,payload))
                    inserted += 1
            db.execute("INSERT INTO edge_import_batch VALUES (?,?,?,?,?,?,?)",
                       (profile,digest,version,day,len(rows),inserted,promoted))
        db.commit()
    except sqlite3.IntegrityError:
        db.rollback()
        raise Rejected("event ID collision; batch rejected") from None
    except BaseException:
        db.rollback()
        raise
    return {"duplicate_file":bool(known),"rows":len(rows),"inserted":inserted,"promoted":promoted}
