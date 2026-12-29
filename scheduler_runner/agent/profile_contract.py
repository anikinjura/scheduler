"""Canonical registration profile v1: shared, pure wire contract.

Scope checks against installed equipment, trusted time, credentials, tenant and
broker identity belong to the respective client and receiver. No I/O.
"""
from datetime import datetime, timedelta, timezone
import json
import re

MAX_VERSION = 2**53 - 1
CODE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
TEST_DURATION = timedelta(hours=24)
CAMERA_METRIC = "cameraRecordingFresh"
CAMERA_SOURCES = frozenset({"local_archive", "cloud_archive"})
EDGE_SOURCES = ("orders", "full-info")
PLACEHOLDERS = frozenset({"unknown", "не_настроен", "не настроен"})

ROOT_FIELDS = frozenset({
    "agentCode", "configRevision", "exchange", "expiresAt", "grants",
    "installationId", "issuedAt", "localPvzId", "mode", "pickupPointCode",
    "registrationId", "schemaVersion", "state", "timezone", "vhost",
})
GRANT_FIELDS = frozenset({
    "collect", "publisher", "routingKey", "schemaVersion", "scope",
    "secretVersion", "send", "stream",
})
CAMERA_SCOPE = frozenset({
    "agentCode", "deviceCode", "metricCode", "pickupPointCode", "source",
})
HEALTH_SCOPE = frozenset({"agentCode", "deviceCode", "pickupPointCode"})
EDGE_SCOPE = frozenset({"agentCode", "pickupPointCode", "sources"})
ROUTES = {
    "technical_state": ("camera.recording", CAMERA_SCOPE),
    "windows_health": ("health.snapshot", HEALTH_SCOPE),
    "edge_capture_diagnostics": ("edge.capture.daily", EDGE_SCOPE),
}
STAMP = re.compile(r"(?a)\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")

class ProfileError(ValueError):
    """Fixed preflight rejection; the message is a code, never a value."""

def _fail(code="invalid_agent_profile"):
    raise ProfileError(code)


def _version(value):
    if type(value) is not int or not 1 <= value <= MAX_VERSION:
        _fail()
    return value


def _code(value, code="invalid_agent_profile"):
    if type(value) is not str or not CODE.fullmatch(value) or value.casefold() in PLACEHOLDERS:
        _fail(code)
    return value


def _local_name(value, code="invalid_agent_profile"):
    if (type(value) is not str or not value or len(value) > 128
            or not value.isprintable() or not value.strip()
            or value.strip().casefold() in PLACEHOLDERS):
        _fail(code)
    return value


def _object(value, fields):
    if type(value) is not dict or set(value) != fields:
        _fail()
    return value


def _timestamp(value):
    if type(value) is not str or not STAMP.fullmatch(value):
        _fail()
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc)
    except ValueError:
        raise ProfileError("invalid_agent_profile") from None


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _fail()
        result[key] = value
    return result


def _constant(_value):
    _fail()


def _parse(raw):
    if type(raw) is not bytes or raw.startswith(b"\xef\xbb\xbf"):
        _fail()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ProfileError("invalid_agent_profile") from None
    try:
        return json.loads(text, object_pairs_hook=_pairs,
                          parse_constant=_constant, parse_float=_constant)
    except ProfileError:
        raise
    except (ValueError, RecursionError):
        raise ProfileError("invalid_agent_profile") from None



def validate_profile(value):
    """Validate intrinsic schema; caller still checks local/server authorization."""
    profile = _object(value, ROOT_FIELDS)
    for field in ("agentCode", "pickupPointCode", "installationId",
                  "registrationId", "vhost", "exchange"):
        _code(profile[field])
    _local_name(profile["localPvzId"])
    if _version(profile["schemaVersion"]) != 1:
        _fail()
    _version(profile["configRevision"])
    if profile["mode"] not in ("test", "production"):
        _fail()
    if profile["state"] not in ("pending", "active", "suspended", "revoked"):
        _fail()
    tz = profile["timezone"]
    if type(tz) is not str or not re.fullmatch(r"[A-Za-z0-9_+-]+(?:/[A-Za-z0-9_+-]+)*", tz):
        _fail()
    issued, expires = _timestamp(profile["issuedAt"]), _timestamp(profile["expiresAt"])
    if expires <= issued or (profile["mode"] == "test" and expires-issued != TEST_DURATION):
        _fail("profile_outside_validity")
    grants = profile["grants"]
    if type(grants) is not list:
        _fail()
    by_stream, by_publisher, identities = {}, {}, set()
    for item in grants:
        _object(item, GRANT_FIELDS)
        stream = item["stream"]
        if type(stream) is not str or stream not in ROUTES:
            _fail()
        if item["routingKey"] != ROUTES[stream][0] or _version(item["schemaVersion"]) != 1:
            _fail()
        publisher = _code(item["publisher"])
        secret_version = _version(item["secretVersion"])
        if type(item["collect"]) is not bool or type(item["send"]) is not bool:
            _fail()
        if by_stream.setdefault(stream, (publisher, secret_version)) != (publisher, secret_version):
            _fail()
        if by_publisher.setdefault(publisher, stream) != stream:
            _fail()
        scope = _object(item["scope"], ROUTES[stream][1])
        if any(scope[k] != profile[k] for k in ("agentCode", "pickupPointCode")):
            _fail()
        if stream == "technical_state":
            device = _code(scope["deviceCode"])
            source = scope["source"]
            if scope["metricCode"] != CAMERA_METRIC or type(source) is not str or source not in CAMERA_SOURCES:
                _fail()
            identity = (stream, device, source)
        elif stream == "windows_health":
            _code(scope["deviceCode"])
            identity = (stream,)
        else:
            sources = scope["sources"]
            if type(sources) is not list or len(sources) != 2 or not all(source in sources for source in EDGE_SOURCES):
                _fail()
            identity = (stream,)
        if identity in identities:
            _fail()
        identities.add(identity)
    return profile


def encode_profile(profile):
    validate_profile(profile)
    try:
        return json.dumps(profile, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (UnicodeError, ValueError, TypeError, RecursionError):
        _fail()


def parse_profile(raw):
    profile = _parse(raw)
    encode_profile(profile)
    return profile
