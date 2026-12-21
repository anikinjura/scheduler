"""Pure local camera measurement contract; v1 matches the flat lab protocol."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re

from .camera_collector import CameraCheck

STREAM = "technical_state"
METRIC = "cameraRecordingFresh"
CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
IDENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
SEGMENT = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}")
MAX_INT = (1 << 53) - 1
SCOPE = ("agentCode", "pickupPointCode", "deviceCode", "metricCode", "source")
ENVELOPE = {"schemaVersion", "stream", "messageId", "entityKey", "revision"}
MEASUREMENTS = ("value", "quality", "reason", "observedAt", "validUntil", "evidenceAt")
RULES = {
    "good": {"fresh": True, "missing": False, "stale": False},
    "degraded": {"lag_tolerated": True},
    "unknown": dict.fromkeys(("timeout", "source_unavailable", "unsupported", "clock_invalid")),
}


class ContractError(ValueError):
    """Fixed rejection code; does not echo the input."""


def _check(ok, reason):
    if not ok:
        raise ContractError(reason)


@dataclass(frozen=True)
class Profile:
    schema_version: int
    paths: tuple[tuple[str, ...], ...]


V1 = Profile(1, tuple((name,) for name in MEASUREMENTS))


@dataclass(frozen=True)
class CameraFact:
    agent_code: str
    pickup_point_code: str
    device_code: str
    source: str
    value: bool | None
    quality: str
    reason: str
    observed_at: str
    valid_until: str
    evidence_at: str | None = None

    @property
    def entity_key(self):
        return ":".join(_fact_scope(self).values())


def _fact_scope(fact):
    return dict(zip(SCOPE, (fact.agent_code, fact.pickup_point_code, fact.device_code, METRIC, fact.source)))


def _timestamp(value):
    _check(isinstance(value, datetime) and value.utcoffset() is not None, "invalid_timestamp")
    result = value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    _parse(result)
    return result


def _parse(value):
    _check(type(value) is str and STAMP.fullmatch(value), "invalid_timestamp")
    try:
        result = datetime.fromisoformat(value[:-1] + "+00:00")
        _check(result.year >= 1970, "timestamp_before_epoch")
        return result
    except ValueError:
        raise ContractError("invalid_timestamp") from None


def _validate_scope(scope):
    _check(all(type(scope[k]) is str and CODE.fullmatch(scope[k]) for k in SCOPE), "invalid_scope")
    _check(scope["source"] in ("local_archive", "cloud_archive") and scope["metricCode"] == METRIC,
           "unsupported_route")


def _validate_values(values):
    quality, reason, value, obs, until, evidence = values
    _check(type(quality) is str and type(reason) is str and reason in RULES.get(quality, {})
           and value is RULES[quality][reason], "inconsistent_measurement")
    observed = _parse(obs)
    _check(0 < (_parse(until) - observed).total_seconds() <= 172800, "invalid_validity_horizon")
    if evidence is not None:
        _check(_parse(evidence) <= observed, "evidence_after_observation")


def normalize_check(check, *, agent_code, pickup_point_code, expected_pvz, device_code, source, valid_until, expected_camera_id=None):
    """Convert one trusted collector result bound to a configured agent/site/device/source."""
    _check(type(check) is CameraCheck and check.camera_id is not None, "no_camera_observation")
    _check(type(expected_pvz) is str and pickup_point_code == expected_pvz, "pickup_point_mismatch")
    local_camera_id = device_code if expected_camera_id is None else expected_camera_id
    _check(type(local_camera_id) is str and local_camera_id == check.camera_id and source == check.source,
           "camera_scope_mismatch")
    observed = _timestamp(check.observed)
    evidence = None if check.evidence is None else _timestamp(check.evidence)
    _check(check.evidence is None or check.evidence <= check.observed, "evidence_after_observation")
    fact = CameraFact(agent_code, pickup_point_code, device_code, source, check.value, check.quality,
                      check.reason, observed, _timestamp(valid_until), evidence)
    _validate_scope(_fact_scope(fact))
    _validate_values(_facts_values(fact))
    return fact


def _facts_values(fact):
    return (fact.quality, fact.reason, fact.value, fact.observed_at, fact.valid_until, fact.evidence_at)


def _pairs(items):
    result = {}
    for key, value in items:
        _check(key not in result, "duplicate_profile_key")
        result[key] = value
    return result


def _profile_from_object(data):
    _check(type(data) is dict and data.keys() == {"schemaVersion", "fields"}, "invalid_profile")
    version, fields = data["schemaVersion"], data["fields"]
    _check(type(version) is int and 1 <= version <= MAX_INT, "invalid_version")
    _check(type(fields) is dict and fields.keys() == set(MEASUREMENTS), "invalid_profile_fields")
    paths = []
    for field in MEASUREMENTS:
        raw = fields[field]
        _check(type(raw) is str and len(raw) <= 129, "invalid_profile_path")
        path = tuple(raw.split("."))
        _check(1 <= len(path) <= 2 and all(SEGMENT.fullmatch(p) for p in path), "invalid_profile_path")
        _check(not set(path) & (ENVELOPE | set(SCOPE) | {"payload", "constructor", "prototype"}),
               "reserved_profile_path")
        _check(not any(p == path[:len(p)] or path == p[:len(path)] for p in paths),
               "conflicting_profile_paths")
        paths.append(path)
    profile = Profile(version, tuple(paths))
    _check(version != 1 or profile == V1, "v1_mapping_is_fixed")
    return profile


def load_profile(path):
    try:
        with Path(path).open("rb") as file:
            raw = file.read(16385)
        _check(len(raw) <= 16384, "profile_too_large")
        return _profile_from_object(json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs))
    except ContractError:
        raise
    except (OSError, ValueError, RecursionError, TypeError):
        raise ContractError("invalid_profile_file") from None


def _profile_fields(profile):
    _check(type(profile) is Profile and type(profile.paths) is tuple and len(profile.paths) == len(MEASUREMENTS)
           and all(type(p) is tuple and all(type(k) is str for k in p) for p in profile.paths), "invalid_profile")
    obj = {"schemaVersion":profile.schema_version, "fields":dict(zip(MEASUREMENTS, map(".".join, profile.paths)))}
    _profile_from_object(obj)
    return obj


def _canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("utf-8")


def canonical_profile_bytes(profile):
    return _canonical(_profile_fields(profile))


def _encode_measurements(profile, values):
    payload = {}
    for field, path in zip(MEASUREMENTS, profile.paths):
        if field not in values:
            continue
        if len(path) == 1:
            payload[path[0]] = values[field]
        else:
            payload.setdefault(path[0], {})[path[1]] = values[field]
    return payload


def build_message(fact, *, message_id, revision, profile=V1):
    _check(type(fact) is CameraFact, "invalid_fact")
    _validate_scope(_fact_scope(fact))
    _profile_fields(profile)
    values = dict(zip(("quality", "reason", "value", "observedAt", "validUntil", "evidenceAt"),
                      _facts_values(fact)))
    if fact.evidence_at is None:
        del values["evidenceAt"]
    payload = _encode_measurements(profile, values)
    message = dict(schemaVersion=profile.schema_version, stream=STREAM, messageId=message_id,
                   entityKey=fact.entity_key, revision=revision, **_fact_scope(fact))
    message.update(payload if profile == V1 else {"payload":payload})
    return validate_message(message, {profile.schema_version:profile})


def decode_message(message, supported_profiles=None):
    """Return canonical measurement names; retain the input envelope separately."""
    _check(type(message) is dict and ENVELOPE | set(SCOPE) <= message.keys(), "invalid_envelope")
    version = message["schemaVersion"]
    profiles = {1:V1} if supported_profiles is None else supported_profiles
    _check(type(version) is int and version in profiles and message["stream"] == STREAM, "unsupported_schema")
    profile = profiles[version]
    _profile_fields(profile)
    _check(profile.schema_version == version, "profile_version_mismatch")
    _validate_scope(message)
    _check(type(message["messageId"]) is str and IDENT.fullmatch(message["messageId"]), "invalid_message_id")
    _check(type(message["revision"]) is int and 1 <= message["revision"] <= MAX_INT, "invalid_revision")
    _check(message["entityKey"] == ":".join(message[k] for k in SCOPE), "entity_key_mismatch")
    fixed = ENVELOPE | set(SCOPE)
    if profile == V1:
        payload = {key:value for key,value in message.items() if key not in fixed}
    else:
        _check(message.keys() == fixed | {"payload"} and type(message["payload"]) is dict, "invalid_envelope")
        payload = message["payload"]
    values = {}
    for field, path in zip(MEASUREMENTS, profile.paths):
        node = payload
        for part in path[:-1]:
            node = node.get(part, {}) if type(node) is dict else {}
        if type(node) is dict and path[-1] in node:
            values[field] = node[path[-1]]
        else:
            _check(field == "evidenceAt", "missing_measurement")
    _check("evidenceAt" not in values or values["evidenceAt"] is not None, "null_evidence")
    _validate_values(tuple(values.get(k) for k in ("quality", "reason", "value", "observedAt", "validUntil", "evidenceAt")))
    _check(payload == _encode_measurements(profile, values), "unexpected_measurement")
    return {**{key: message[key] for key in (*SCOPE, "messageId", "revision")}, **values}


def validate_message(message, supported_profiles=None):
    """Default decoder accepts v1 only; other versions need an explicit profile."""
    decode_message(message, supported_profiles)
    return message


def profiles_from_files(files):
    profiles = {}
    for path in files:
        profile = load_profile(path)
        _check(profile.schema_version not in profiles, "duplicate_profile_version")
        profiles[profile.schema_version] = profile
    return profiles


def canonical_bytes(message, supported_profiles=None):
    return _canonical(validate_message(message, supported_profiles))
