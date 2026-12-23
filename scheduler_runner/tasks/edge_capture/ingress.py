"""Bounded local Edge diagnostic ingress; no browser, network, or database."""
from __future__ import annotations

import hashlib
import json
import re
import stat
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

MAX_FILE = 16 * 1024 * 1024
MAX_BATCH = 128 * 1024
MAX_ROWS = 30_000
LIVE_ROWS = 101  # 100 snapshots plus a single capture receipt
MOSCOW = timezone(timedelta(hours=3))
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
ID = re.compile(r"[0-9a-f]{64}")
CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
AREAS = frozenset(("выдача","поиск","другая страница","приём возврата","отчёт"))
SOURCES = frozenset(("orders","full-info"))
COUNTS = ("detected","saved","duplicates","rejected","failed","skipped")
REASONS = frozenset("""invalid-posting-id invalid-price unsupported-currency invalid-order-id invalid-item
invalid-exemplar items-limit exemplars-limit elements-limit duplicate-item duplicate-exemplar unknown-status
message-limit postings-limit storage-read storage-write queue-limit processing-error daily-limit paused""".split())
KINDS = {
    "http": {"method","status","completedAt"}, "timing": {"durationMs","encodedBytes","decodedBytes","status"},
    "ui": set(), "control": set(), "schema": {"result","fields","paths"}, "snapshot-error": {"reason"},
}
BASE = frozenset(("kind","at","area","signal","page","tab","sequence","visible"))


class Rejected(ValueError):
    """Fixed diagnostic reason only."""


@dataclass(frozen=True)
class Scope:
    agent: str
    point: str
    profile: str

    def __post_init__(self):
        require(all(type(s) is str and CODE.fullmatch(s) for s in (self.agent,self.point,self.profile)), "bad_scope")


@dataclass(frozen=True)
class Row:
    kind: str
    key: str
    day: str
    data: bytes


@dataclass(frozen=True)
class NormalizedBatch:
    scope: Scope
    batch_id: str
    source: str
    rows: tuple[Row,...]
    duplicates: int = 0


def require(ok, reason):
    if not ok:
        raise Rejected(reason)


def _pairs(items):
    result = {}
    for key,value in items:
        require(key not in result, "duplicate_json_key")
        result[key] = value
    return result


def _constant(raw):
    raise Rejected("invalid_number")


def parse(raw, limit):
    require(type(raw) is bytes and 0 < len(raw) <= limit, "size_limit")
    try:
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant)
    except Rejected:
        raise
    except (UnicodeError, RecursionError, ValueError):
        raise Rejected("invalid_json") from None
    work = [(doc,0)]
    while work:
        value, depth = work.pop()
        require(depth <= 12, "depth_limit")
        if type(value) is dict:
            work.extend((v,depth+1) for v in value.values())
        elif type(value) is list:
            work.extend((v,depth+1) for v in value)
        elif type(value) is float:
            require(abs(value) != float("inf"), "invalid_number")
    return doc


def canonical(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=True, separators=(",",":"), allow_nan=False).encode("ascii")


def day_for(at):
    require(type(at) is str and STAMP.fullmatch(at), "invalid_timestamp")
    try:
        dt = datetime.fromisoformat(at[:-1]+"+00:00")
        require(dt.year >= 1970, "invalid_timestamp")
        return dt.astimezone(MOSCOW).date().isoformat()
    except (ValueError, OverflowError):
        raise Rejected("invalid_timestamp") from None


def _shape(doc, required, optional=()):
    require(type(doc) is dict and set(required) <= doc.keys() <= set(required)|set(optional), "unsupported_fields")


def _int(value, minimum=0, maximum=2**53-1):
    require(type(value) is int and minimum <= value <= maximum, "invalid_integer")
    return value


def _snapshot_payload(doc, level=0, budget=None):
    if budget is None:
        budget = [1000]
    required = {"price","currencyCode","postingId" if level == 0 else "id"}
    optional = ({"orderId","statusGroup","issues","items"} if level == 0 else {"exemplars"} if level == 1 else set())
    _shape(doc,required,optional)
    require(doc["currencyCode"] == "RUB" and type(doc["price"]) in (int,float) and 0 <= doc["price"] <= 1e12, "invalid_snapshot")
    for field in ("postingId","orderId","id"):
        if field in doc:
            value = doc[field]
            require(type(value) is str and re.fullmatch(r"[1-9][0-9]{0,15}",value) and int(value)<=2**53-1, "invalid_snapshot")
    if "statusGroup" in doc:
        require(doc["statusGroup"] in ("Success","Neutral","Warning","Error"),"invalid_snapshot")
    for field in ("items","exemplars"):
        if field in doc:
            children = doc[field]
            require(type(children) is list and len(children) <= 100, "nested_limit")
            for child in children:
                budget[0] -= 1
                require(budget[0] >= 0,"nested_limit")
                _snapshot_payload(child,level+1,budget)


def _reasons(obj):
    require(type(obj) is dict and obj.keys() <= REASONS, "invalid_reasons")
    return {reason:_int(count,1,1_000_000) for reason,count in obj.items()}


def _row(doc, version, expected_day=None, *, live=False):
    require(type(doc) is dict, "invalid_row")
    kind = doc.get("kind")
    require(type(kind) is str, "unsupported_kind")
    day = day_for(doc.get("at"))
    require(expected_day is None or day == expected_day,"date_mismatch")
    require(type(doc.get("area")) is str and doc["area"] in AREAS,"invalid_area")
    if kind in ("snapshot","snapshot-batch"):
        require(type(doc.get("source")) is str and doc["source"] in SOURCES,"invalid_source")
        require(doc.get("day") in (None,day),"date_mismatch")
        data = {"source":doc["source"]}
        if kind == "snapshot":
            _shape(doc,{"kind","at","area","source","observationId","accounting", "issues" if live else "snapshot"},
                   {"day","page","tab","signal","completeness"})
            require(doc["accounting"]=="unconfirmed" and type(doc["observationId"]) is str and ID.fullmatch(doc["observationId"]), "invalid_snapshot_identity")
            if not live:
                _snapshot_payload(doc["snapshot"])
            issues = doc["issues"] if live else doc["snapshot"].get("issues",[])
            require(type(issues) is list and len(issues) <= len(REASONS) and
                    all(type(i) is str and i in REASONS for i in issues), "invalid_reasons")
            completeness = doc.get("completeness","unknown")
            require((version == 10 and completeness == "unknown" and not issues) or
                    (version == 11 and (completeness == "unknown" and not issues or
                       completeness == ("partial" if issues else "complete"))),
                    "invalid_completeness")
            data.update(completeness=completeness,issues=sorted(set(issues)))
            # The opaque observation ID is local only. No raw fields or price enter Row.
            key = f"snapshot:{day}:{doc['source']}:{doc['observationId']}"
        else:
            require(version==11, "unsupported_kind")
            _shape(doc,{"kind","at","area","source","batchId","partial","reasons","partialReasons","attempts",*COUNTS},
                   {"day","page","tab","signal"})
            require(type(doc["batchId"]) is str and UUID.fullmatch(doc["batchId"]),"invalid_batch_id")
            data.update((k,_int(doc[k],0,1_000_000)) for k in COUNTS)
            require(data["detected"]==sum(data[k] for k in COUNTS[1:]),"invalid_capture_totals")
            data.update(partial=_int(doc["partial"],0,data["detected"]),attempts=_int(doc["attempts"],0,3),
                        reasons=_reasons(doc["reasons"]),partialReasons=_reasons(doc["partialReasons"]))
            key = "receipt:"+doc["batchId"]
    else:
        require(kind in KINDS,"unsupported_kind")
        # No fuzzy identity for history without stable page/sequence.
        require(type(doc.get("page")) is str and UUID.fullmatch(doc["page"]) and "sequence" in doc,
                "ambiguous_historical_row")
        if version == 10 and kind == "snapshot-error":
            _shape(doc, BASE, {"reason","count"})
            if "count" in doc:
                _int(doc["count"],0,1_000_000)
        else:
            _shape(doc, BASE | KINDS[kind])
        require(type(doc["tab"]) is str and UUID.fullmatch(doc["tab"]) and type(doc["visible"]) is bool and
                type(doc["signal"]) is str and len(doc["signal"]) <= 192, "invalid_diagnostic")
        key = f"diagnostic:{doc['page']}:{_int(doc['sequence'],1)}"
        data = {"kind":kind,"area":doc["area"],"visible":doc["visible"]}
        if kind in ("http","timing"):
            status = doc["status"]
            require(status in ("error",None) or type(status) is int and 100 <= status <= 599,"invalid_status")
            data["status"] = status
            if kind == "http":
                require(doc["method"] in ("GET","POST","PUT","PATCH","DELETE","other"),"invalid_method")
                data["method"] = doc["method"]
                require(type(doc["completedAt"]) in (int,float) and 0<=doc["completedAt"]<=2**53-1,"invalid_timestamp")
            else:
                for k in ("durationMs","encodedBytes","decodedBytes"):
                    _int(doc[k])
        if kind == "snapshot-error":
            reason=doc.get("reason","unknown")
            require(type(reason) is str and (reason in REASONS or version==10 and reason=="unknown"),"invalid_reasons")
            data["reason"] = reason
        if kind == "schema":
            require(doc["result"] in ("ok","partial","skip","large","invalid"),"invalid_schema_result")
            require(all(type(doc[k]) is list and len(doc[k]) <= 200 and
                        all(type(s) is str and len(s)<=1500 for s in doc[k]) for k in ("fields","paths")),
                    "invalid_schema_shape")
            data["result"] = doc["result"]
    # The first snapshot timestamp can differ across overlapping captures with an
    # identical day/source/hash; do not make tab or save timestamp part of its identity.
    if kind != "snapshot":
        data["at"] = doc["at"]
    return Row(kind if kind in ("snapshot","snapshot-batch") else "diagnostic",key,day,canonical(data))


def _normalize(doc, scope, source, batch_id, version, expected_day=None):
    require(type(scope) is Scope, "bad_scope")
    require(type(doc["events"]) is list and len(doc["events"]) <= (LIVE_ROWS if source=="live" else MAX_ROWS),"row_limit")
    unique = {}
    for event in doc["events"]:
        row = _row(event,version,expected_day,live=source=="live")
        require(row.key not in unique or unique[row.key] == row,"row_conflict")
        unique[row.key] = row
    return NormalizedBatch(scope,batch_id,source,tuple(unique.values()),len(doc["events"])-len(unique))


def export_document(raw, *, recover_mixed_v11=False):
    doc = parse(raw,MAX_FILE)
    _shape(doc, {"version", "stats", "events"}, {"day", "timezone", "exporterBuild", "eventBuilds"})
    version = doc["version"]
    require(type(version) is int and version in (10,11),"unsupported_export_version")
    require(type(doc["stats"]) is dict,"invalid_stats")
    if "exporterBuild" in doc or "eventBuilds" in doc:
        def valid_build(value):
            return isinstance(value, str) and re.fullmatch(
                r"(?:0|[1-9][0-9]{0,4})(?:\.(?:0|[1-9][0-9]{0,4})){2,3}", value
            ) is not None

        builds, events = doc.get("eventBuilds"), doc["events"]
        require(version == 11 and valid_build(doc.get("exporterBuild"))
                and isinstance(events, list) and isinstance(builds, list)
                and len(builds) == len(events) <= MAX_ROWS
                and all(b is None or valid_build(b) for b in builds),
                "invalid_export_provenance")
    expected = doc.get("day")
    if "day" in doc or "timezone" in doc:
        require(type(expected) is str and doc.get("timezone")=="Europe/Moscow" and
                day_for(expected+"T00:00:00.000Z")==expected,"invalid_export_day")
    if recover_mixed_v11:
        require(version == 11 and expected is not None and
                "exporterBuild" not in doc and "eventBuilds" not in doc,
                "not_mixed_v11_export")
        events = doc["events"]
        require(type(events) is list and len(events) <= MAX_ROWS, "row_limit")
        recovered = False
        for event in events:
            if type(event) is dict and "_captureBuild" in event:
                require(type(event.get("kind")) is str and event["kind"] in KINDS and
                        event["_captureBuild"] == "0.11.0", "invalid_recovery_build")
                del event["_captureBuild"]
                recovered = True
        require(recovered, "not_mixed_v11_export")
    return doc,version,expected


def from_export(raw, scope, *, recover_mixed_v11=False):
    doc,version,expected=export_document(raw, recover_mixed_v11=recover_mixed_v11)
    return _normalize(doc,scope,"file",hashlib.sha256(raw).hexdigest(),version,expected)


def from_live(raw, scope):
    doc = parse(raw,MAX_BATCH)
    _shape(doc,{"ingressVersion","batchId","events"})
    require(type(doc["ingressVersion"]) is int and doc["ingressVersion"]==1,"unsupported_ingress")
    require(type(doc["batchId"]) is str and UUID.fullmatch(doc["batchId"]),"invalid_batch_id")
    return _normalize(doc,scope,"live",doc["batchId"],11)


def read_export(path, scope, *, recover_mixed_v11=False):
    path = Path(path)
    require(stat.S_ISREG(path.lstat().st_mode),"invalid_file")
    with path.open("rb") as source:
        return from_export(source.read(MAX_FILE+1),scope,recover_mixed_v11=recover_mixed_v11)


def summarize(batch):
    result = dict(snapshot=0,diagnostic=0,**{"snapshot-batch":0})
    for row in batch.rows:
        result[row.kind] += 1
    return dict(result, duplicates=batch.duplicates)


def from_priced_live(raw, scope):
    """Byte-bounded raw form for local test callers."""
    return priced_live_document(parse(raw,MAX_BATCH),scope)


def priced_live_document(doc,scope):
    """Use only with an already structure/byte-bounded framing reader."""
    from .price_model import observe
    _shape(doc,{"ingressVersion","batchId","events"})
    require(type(doc["ingressVersion"]) is int and doc["ingressVersion"]==2,"unsupported_ingress")
    require(type(doc["batchId"]) is str and UUID.fullmatch(doc["batchId"]),"invalid_batch_id")
    require(type(doc["events"]) is list and len(doc["events"])<=LIVE_ROWS,"row_limit")
    prices={}
    diagnostic=[]
    for row in doc["events"]:
        require(type(row) is dict,"invalid_row")
        if row.get("kind")=="snapshot":
            price=observe(row,scope)
            previous=prices.get(price.key)
            require(previous is None or (previous.semantics(),previous.quality_view())==
                    (price.semantics(),price.quality_view()),"price_observation_conflict")
            prices.setdefault(price.key,price)
            safe={k:v for k,v in row.items() if k!="snapshot"}
            safe["issues"]=list(price.issues)
            diagnostic.append(safe)
        else:
            diagnostic.append(row)
    normalized=_normalize(dict(doc,events=diagnostic),scope,"live",doc["batchId"],11)
    return normalized,tuple(prices.values())
