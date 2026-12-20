"""Contract v1. No I/O. Import from the laboratory package/path."""
import json
import re
from datetime import datetime, timezone

CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
IDENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}\Z")
STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\Z")
METRIC = "cameraRecordingFresh"
SAMPLE = frozenset("agentCode pickupPointCode deviceCode metricCode source value quality reason observedAt validUntil".split())
IDENTITY = ("agentCode","pickupPointCode","deviceCode","metricCode","source")
ENVELOPE = frozenset("schemaVersion messageId stream entityKey revision".split())
RULES = {
    "good": {"fresh": True, "missing": False, "stale": False},
    "degraded": {"lag_tolerated": True},
    "unknown": dict.fromkeys(("timeout","source_unavailable","unsupported","clock_invalid")),
}

def stamp(ms):
    seconds, tail = divmod(ms, 1000)
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{tail:03d}Z"

def millis(value):
    if not isinstance(value, str) or not STAMP.fullmatch(value):
        raise ValueError("expected UTC ISO 8601 with milliseconds")
    parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    if parsed.year < 1970:
        raise ValueError("timestamp before epoch")
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = parsed - epoch
    return (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000

def key_of(record):
    return ":".join(record[k] for k in IDENTITY)

def canonical(record):
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)

def _check(record, required):
    if type(record) is not dict or not required <= record.keys() or record.keys() - (required | {"evidenceAt"}):
        raise ValueError("unexpected or missing fields")
    if any(type(record[k]) is not str or not CODE.fullmatch(record[k]) for k in IDENTITY):
        raise ValueError("invalid scope code")
    if record["metricCode"] != METRIC or record["source"] not in ("local_archive","cloud_archive"):
        raise ValueError("unsupported route")
    quality, reason, value = record["quality"], record["reason"], record["value"]
    if type(quality) is not str or type(reason) is not str or reason not in RULES.get(quality, {}) or value is not RULES[quality][reason]:
        raise ValueError("inconsistent observation value, quality or reason")
    observed, until = millis(record["observedAt"]), millis(record["validUntil"])
    if not 0 < until-observed <= 172800000:
        raise ValueError("invalid validity horizon")
    if "evidenceAt" in record and millis(record["evidenceAt"]) > observed:
        raise ValueError("evidence after observation")

def validate_sample(doc):
    _check(doc, SAMPLE | {"sampleId"})
    if type(doc["sampleId"]) is not str or not IDENT.fullmatch(doc["sampleId"]):
        raise ValueError("invalid sampleId")
    return doc

def validate_message(doc):
    _check(doc, SAMPLE | ENVELOPE)
    if type(doc["schemaVersion"]) is not int or doc["schemaVersion"] != 1 or doc["stream"] != "technical_state":
        raise ValueError("unsupported schema or stream")
    if type(doc["messageId"]) is not str or not IDENT.fullmatch(doc["messageId"]):
        raise ValueError("invalid messageId")
    if doc["entityKey"] != key_of(doc) or type(doc["revision"]) is not int or not 1 <= doc["revision"] <= 2**53-1:
        raise ValueError("invalid entity key or revision")
    return doc
