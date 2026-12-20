"""Small versioned operations wire contracts; payloads are interpreted per stream."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re
from uuid import UUID

CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
FIELD = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,47}")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
ENV = set("schemaVersion stream messageId agentCode pickupPointCode deviceCode revision observedAt reason payload".split())


@dataclass(frozen=True)
class Stream:
    name: str
    route: str
    fields: tuple
    validate_reading: object
    validate_envelope: object = None


def canonical(obj):
    return json.dumps(obj, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def strict_json(data):
    def pairs(items):
        obj = {}
        for k, v in items:
            if k in obj:
                raise ValueError("duplicate key")
            obj[k] = v
        return obj

    def nonfinite(_):
        raise ValueError("invalid number")
    return json.loads(data, object_pairs_hook=pairs, parse_constant=nonfinite)


def stamp(now):
    if now.utcoffset() is None:
        raise ValueError("UTC clock required")
    return now.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def millis(value):
    if not isinstance(value, str) or not STAMP.fullmatch(value):
        raise ValueError("invalid timestamp")
    parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    delta = parsed - datetime(1970, 1, 1, tzinfo=timezone.utc)
    if delta.days < 0:
        raise ValueError("invalid timestamp")
    return (delta.days*86400 + delta.seconds)*1000 + delta.microseconds//1000


def codes(*items):
    return all(type(v) is str and CODE.fullmatch(v) for v in items)


def profile(stream, obj):
    if type(obj) is not dict or set(obj) != {"stream", "schemaVersion", "fields"} or obj["stream"] != stream.name:
        raise ValueError("invalid profile")
    version, fields = obj["schemaVersion"], obj["fields"]
    if (type(version) is not int or not 1 <= version <= 2**31-1 or
            type(fields) is not dict or set(fields) != set(stream.fields) or
            not all(type(v) is str and FIELD.fullmatch(v) for v in fields.values()) or
            len(set(fields.values())) != len(fields)):
        raise ValueError("invalid profile")
    return obj


def validate(stream, doc, profiles):
    if (type(doc) is not dict or set(doc) != ENV or doc["stream"] != stream.name or
            not codes(doc["agentCode"], doc["pickupPointCode"], doc["deviceCode"]) or
            type(doc["revision"]) is not int or not 1 <= doc["revision"] <= 2**53-1 or
            type(doc["messageId"]) is not str or str(UUID(doc["messageId"])) != doc["messageId"]):
        raise ValueError("invalid envelope")
    version = doc["schemaVersion"]
    if type(version) is not int or version not in profiles:
        raise ValueError("unsupported_schema")
    cfg = profile(stream, profiles[version])
    if cfg["schemaVersion"] != version:
        raise ValueError("profile version mismatch")
    mapping = cfg["fields"]
    if type(doc["payload"]) is not dict or set(doc["payload"]) != set(mapping.values()):
        raise ValueError("invalid payload")
    millis(doc["observedAt"])
    reading = {key: doc["payload"][wire] for key, wire in mapping.items()}
    stream.validate_reading(doc["reason"], reading)
    if stream.validate_envelope is not None:
        stream.validate_envelope(doc, reading)
    return doc
