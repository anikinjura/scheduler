"""Pure draft daily KPI contract: no runtime configuration or providers."""
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
from pathlib import Path
import re
from uuid import UUID

STREAM = "pvz_daily_kpi"
MAX_WIRE_INTEGER = (1 << 53) - 1  # exact in JSON JavaScript and fits SQLite INTEGER
FIELDS = ("report_date", "observed_at", "issued_packages", "direct_flow", "return_flow")
COUNTERS = (("giveout", "value"), ("direct_flow_total", "total_carriages"),
            ("return_flow_total", "total_carriages"))
ENVELOPE = {"schemaVersion", "stream", "messageId", "agentCode", "pickupPointCode", "revision", "payload"}
SEGMENT = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}")
CODE = re.compile(r"[^\W_][\w.-]{0,127}")
UTC_MS = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")


class ContractError(ValueError):
    """Fixed reason code; never carries a source payload."""


def _check(ok, reason):
    if not ok:
        raise ContractError(reason)


@dataclass(frozen=True)
class Fact:
    pickup_point_code: str
    report_date: str
    observed_at: str
    issued_packages: int
    direct_flow: int
    return_flow: int


@dataclass(frozen=True)
class Profile:
    schema_version: int
    paths: tuple


def _day(value):
    try:
        _check(type(value) is str and date.fromisoformat(value).isoformat() == value, "invalid_date")
    except (ValueError, TypeError):
        raise ContractError("invalid_date") from None


def _code(value):
    _check(type(value) is str and CODE.fullmatch(value), "invalid_code")


def _counts(values):
    _check(all(type(n) is int and 0 <= n <= MAX_WIRE_INTEGER for n in values), "invalid_count")


def _stamp(value):
    _check(type(value) is str and UTC_MS.fullmatch(value), "invalid_observed_at")
    try:
        datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        raise ContractError("invalid_observed_at") from None


def _successful(block):
    return type(block) is dict and not any(
        k in block for k in ("error", "error_code", "error_message", "errors")
    ) and ("success" not in block or block["success"] is True)


def normalize_result(result, expected_pvz, expected_date, observed_at, extraction_source):
    """Accept an unwrapped legacy or new job payload, not a job/batch wrapper.

    Provenance must be supplied by the caller, not taken from payload or parser API name.
    `api_only` means verified no DOM fallback; `synthetic_fixture` is test-boundary only.
    expected_pvz is an already resolved exact identity (no name-to-code heuristic).
    """
    _check(extraction_source in ("api_only", "synthetic_fixture"), "unverified_extraction_source")
    _code(expected_pvz)
    _day(expected_date)
    _check(isinstance(observed_at, datetime) and observed_at.utcoffset() is not None, "invalid_observed_at")
    observed = observed_at.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    _check(_successful(result), "invalid_parser_result")
    _check(result.get("location_info") == expected_pvz, "pickup_point_mismatch")
    actual_date = result.get("execution_date")
    _day(actual_date)
    _check(actual_date == expected_date, "report_date_mismatch")
    summary = result.get("summary")
    _check(_successful(summary), "invalid_summary")
    values = []
    for group, key in COUNTERS:
        block = summary.get(group)
        _check(_successful(block) and key in block, "missing_or_failed_counter")
        values.append(block[key])
    _counts(values)
    return Fact(expected_pvz, expected_date, observed, *values)


def _paths(obj):
    _check(type(obj) is dict and set(obj) == {"schemaVersion", "fields"}, "invalid_profile")
    version, fields = obj["schemaVersion"], obj["fields"]
    _check(type(version) is int and 1 <= version <= MAX_WIRE_INTEGER, "invalid_version")
    _check(type(fields) is dict and set(fields) == set(FIELDS), "invalid_profile_fields")
    paths = []
    for name in FIELDS:
        value = fields[name]
        _check(type(value) is str and len(value) <= 129, "invalid_path")
        path = tuple(value.split("."))
        _check(1 <= len(path) <= 2 and all(SEGMENT.fullmatch(p) for p in path), "invalid_path")
        _check(not any(p in {"payload", "__proto__", "prototype", "constructor"} for p in path),
               "invalid_path")
        _check(not any(old == path[:len(old)] or path == old[:len(path)] for old in paths),
               "profile_path_conflict")
        paths.append(path)
    return Profile(version, tuple(paths))


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _check(key not in result, "duplicate_profile_key")
        result[key] = value
    return result


def load_profile(path):
    try:
        with Path(path).open("rb") as stream:
            raw = stream.read(16385)
        _check(len(raw) <= 16384, "profile_too_large")
        return _paths(json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs))
    except ContractError:
        raise
    except (OSError, ValueError, RecursionError, TypeError):
        raise ContractError("invalid_profile_file") from None


def _profile(profile):
    _check(type(profile) is Profile and type(profile.paths) is tuple and len(profile.paths) == len(FIELDS)
           and all(type(p) is tuple and all(type(k) is str for k in p) for p in profile.paths),
           "invalid_profile")
    return _paths({"schemaVersion": profile.schema_version,
                   "fields": dict(zip(FIELDS, map(".".join, profile.paths)))})


def _payload(profile, values):
    payload = {}
    for path, value in zip(profile.paths, values):
        if len(path) == 1:
            payload[path[0]] = value
        else:
            payload.setdefault(path[0], {})[path[1]] = value
    return payload


def make_message(fact, agent_code, revision, message_id, profile):
    _check(type(fact) is Fact, "invalid_fact")
    profile = _profile(profile)
    if type(message_id) is UUID:
        message_id = str(message_id)
    message = dict(schemaVersion=profile.schema_version, stream=STREAM, messageId=message_id,
                   agentCode=agent_code, pickupPointCode=fact.pickup_point_code, revision=revision,
                   payload=_payload(profile, tuple(getattr(fact, field) for field in FIELDS)))
    validate_message(message, {profile.schema_version: profile})
    return message


def validate_message(message, supported_profiles):
    _check(type(message) is dict and set(message) == ENVELOPE and message["stream"] == STREAM,
           "invalid_envelope")
    version = message["schemaVersion"]
    _check(type(version) is int and version in supported_profiles, "unsupported_version")
    profile = _profile(supported_profiles[version])
    _check(profile.schema_version == version, "profile_version_mismatch")
    _code(message["agentCode"])
    _code(message["pickupPointCode"])
    _check(type(message["revision"]) is int and 1 <= message["revision"] <= MAX_WIRE_INTEGER, "invalid_revision")
    mid = message["messageId"]
    try:
        _check(type(mid) is str and str(UUID(mid)) == mid, "invalid_message_id")
    except (ValueError, TypeError):
        raise ContractError("invalid_message_id") from None
    payload, values = message["payload"], []
    for path in profile.paths:
        node = payload
        for part in path:
            _check(type(node) is dict and part in node, "invalid_payload")
            node = node[part]
        values.append(node)
    _day(values[0])
    _stamp(values[1])
    _counts(values[2:])
    _check(payload == _payload(profile, values), "unexpected_payload_fields")


def canonical_bytes(message, supported_profiles):
    validate_message(message, supported_profiles)
    return json.dumps(message, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def canonical_profile_bytes(profile):
    """Stable identity of a validated profile, independent of JSON formatting."""
    checked = _profile(profile)
    document = {"schemaVersion": checked.schema_version,
                "fields": dict(zip(FIELDS, map(".".join, checked.paths)))}
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
