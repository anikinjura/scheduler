"""Read-only v1 agent profile preflight for local startup.

The caller authenticates the profile source and supplies the trusted local
binding plus the issued (stream, publisher, secret version) references.  This module
never opens a network connection, a database, a task module or a secret: it
only reads the profile file and the existing local INI.
"""
from configparser import ConfigParser, Error as ParserError
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re

DEFAULT_CONFIG_PATH = r"C:\tools\pvz_config.ini"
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
SHA256 = re.compile(r"[0-9a-f]{64}")


class ProfileError(ValueError):
    """Fixed preflight rejection; the message is a code, never a value."""


@dataclass(frozen=True)
class LocalConfig:
    mode: str
    pvz_id: str
    agent_code: str | None


@dataclass(frozen=True)
class LocalBinding:
    """Trusted local identity and the only assignments the caller allows."""

    installation_id: str
    registration_id: str
    mode: str
    agent_code: str
    pickup_point_code: str
    vhost: str
    exchange: str
    cameras: frozenset = frozenset()
    health_device: str | None = None
    edge: bool = False
    timezone: str = "Europe/Moscow"


@dataclass(frozen=True)
class VerifiedProfile:
    canonical: bytes
    revision: int
    sha256: str
    streams: tuple  # Informational only. Each grant has separate collect/send permissions.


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
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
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
    if raw.startswith(b"\xef\xbb\xbf"):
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


def _scope(stream, scope, agent_code, pickup_point_code, binding):
    if (scope["agentCode"] != agent_code
            or scope["pickupPointCode"] != pickup_point_code):
        _fail()
    if stream == "technical_state":
        device = _code(scope["deviceCode"])
        if scope["metricCode"] != CAMERA_METRIC:
            _fail()
        source = scope["source"]
        if type(source) is not str or source not in CAMERA_SOURCES:
            _fail()
        if (device, source) not in binding.cameras:
            _fail()
        return (stream, device, source)
    if stream == "windows_health":
        device = _code(scope["deviceCode"])
        if binding.health_device is None or device != binding.health_device:
            _fail()
        return (stream, device)
    sources = scope["sources"]
    if (not binding.edge or type(sources) is not list or len(sources) != 2
            or not all(source in sources for source in EDGE_SOURCES)):
        _fail()
    return (stream,)


def _validate_profile(value, binding, refs):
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
    if profile["state"] != "active" or profile["timezone"] != binding.timezone:
        _fail()
    if (profile["installationId"] != binding.installation_id
            or profile["registrationId"] != binding.registration_id
            or profile["mode"] != binding.mode
            or profile["agentCode"] != binding.agent_code
            or profile["pickupPointCode"] != binding.pickup_point_code
            or profile["vhost"] != binding.vhost
            or profile["exchange"] != binding.exchange):
        _fail()
    grants = profile["grants"]
    if type(grants) is not list:
        _fail()
    agent_code, pickup_point_code = (profile["agentCode"],
                                     profile["pickupPointCode"])
    by_stream = {}
    scopes = set()
    enabled = []
    for grant in grants:
        item = _object(grant, GRANT_FIELDS)
        stream = item["stream"]
        if type(stream) is not str or stream not in ROUTES:
            _fail()
        if item["routingKey"] != ROUTES[stream][0]:
            _fail()
        if _version(item["schemaVersion"]) != 1:
            _fail()
        _code(item["publisher"])
        if type(item["collect"]) is not bool or type(item["send"]) is not bool:
            _fail()
        version = _version(item["secretVersion"])
        scope = _object(item["scope"], ROUTES[stream][1])
        identity = _scope(stream, scope, agent_code, pickup_point_code,
                          binding)
        if identity in scopes:
            _fail()
        scopes.add(identity)
        ref = (item["publisher"], version)
        if (stream, *ref) not in refs or by_stream.setdefault(stream, ref) != ref:
            _fail()
        if (item["collect"] or item["send"]) and stream not in enabled:
            enabled.append(stream)
    if len({publisher for publisher, _ in by_stream.values()}) != len(by_stream):
        _fail()
    return enabled


def _validity(profile, now):
    issued = _timestamp(profile["issuedAt"])
    expires = _timestamp(profile["expiresAt"])
    if expires <= issued:
        _fail("profile_outside_validity")
    if (profile["mode"] == "test"
            and expires - issued != TEST_DURATION):
        _fail("profile_outside_validity")
    if not issued <= now < expires:
        _fail("profile_outside_validity")


def _revision(revision, digest, previous_revision, previous_sha256,
              first_install):
    if type(first_install) is not bool:
        _fail("profile_revision_conflict")
    if first_install:
        if previous_revision is not None or previous_sha256 is not None:
            _fail("profile_revision_conflict")
        return
    if (type(previous_revision) is not int or not 1 <= previous_revision <= MAX_VERSION
            or type(previous_sha256) is not str
            or not SHA256.fullmatch(previous_sha256)):
        _fail("profile_revision_conflict")
    if (revision < previous_revision
            or (revision == previous_revision and digest != previous_sha256)):
        _fail("profile_revision_conflict")


def _binding(binding):
    if not isinstance(binding, LocalBinding):
        _fail("invalid_local_binding")
    for value in (binding.installation_id, binding.registration_id,
                  binding.agent_code, binding.pickup_point_code,
                  binding.vhost, binding.exchange):
        _code(value, "invalid_local_binding")
    if binding.mode not in ("test", "production"):
        _fail("invalid_local_binding")
    if type(binding.timezone) is not str or not re.fullmatch(r"[A-Za-z0-9_+-]+(?:/[A-Za-z0-9_+-]+)*", binding.timezone):
        _fail("invalid_local_binding")
    if type(binding.edge) is not bool:
        _fail("invalid_local_binding")
    if not isinstance(binding.cameras, (set, frozenset)):
        _fail("invalid_local_binding")
    cameras = set()
    for pair in binding.cameras:
        if type(pair) is not tuple or len(pair) != 2:
            _fail("invalid_local_binding")
        device, source = pair
        _code(device, "invalid_local_binding")
        if type(source) is not str or source not in CAMERA_SOURCES:
            _fail("invalid_local_binding")
        cameras.add(pair)
    if binding.health_device is not None:
        _code(binding.health_device, "invalid_local_binding")
    return replace(binding, cameras=frozenset(cameras))


def _references(refs):
    if not isinstance(refs, (set, frozenset)):
        _fail("invalid_profile_reference")
    checked = set()
    for item in refs:
        if type(item) is not tuple or len(item) != 3:
            _fail("invalid_profile_reference")
        stream, publisher, version = item
        if type(stream) is not str or stream not in ROUTES:
            _fail("invalid_profile_reference")
        _code(publisher, "invalid_profile_reference")
        if type(version) is not int or not 1 <= version <= MAX_VERSION:
            _fail("invalid_profile_reference")
        checked.add(item)
    return frozenset(checked)


def local_config_path(environ=None):
    values = os.environ if environ is None else environ
    raw = values.get("PVZ_CONFIG_PATH", DEFAULT_CONFIG_PATH)
    if type(raw) is not str or not raw:
        _fail("invalid_local_binding")
    return Path(raw)


def _ini_value(values, key):
    if key not in values:
        _fail("invalid_local_binding")
    value = values[key]
    if (type(value) is not str or not value
            or value.strip().casefold() in PLACEHOLDERS):
        _fail("invalid_local_binding")
    return value


def read_local_config(environ=None):
    """Read the existing INI in place; never create, rewrite or export it."""
    try:
        text = local_config_path(environ).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError, ValueError):
        raise ProfileError("invalid_local_binding") from None
    parser = ConfigParser(interpolation=None)
    try:
        parser.read_string(text)
    except ParserError:
        raise ProfileError("invalid_local_binding") from None
    defaults = parser.defaults()
    mode = _ini_value(defaults, "env_mode")
    if mode not in ("test", "production"):
        _fail("invalid_local_binding")
    pvz_id = _local_name(_ini_value(defaults, "pvz_id"),
                         "invalid_local_binding")
    agent_code = defaults.get("agent_code")
    if agent_code is not None:
        if (not agent_code
                or agent_code.strip().casefold() in PLACEHOLDERS):
            _fail("invalid_local_binding")
        _code(agent_code, "invalid_local_binding")
    return LocalConfig(mode, pvz_id, agent_code)


def load_profile(path, binding, refs, now, *, previous_revision=None,
                 previous_sha256=None, first_install=False, environ=None):
    """Validate one v1 profile against the trusted local binding.

    The caller authenticates the source. refs is a set of trusted
    (stream, publisher, secretVersion) tuples without any credentials.
    Supply a trusted UTC now and the revision/digest for this registration.
    Only a genuinely new installation may pass first_install=True.
    """
    binding = _binding(binding)
    refs = _references(refs)
    if not isinstance(now, datetime) or now.tzinfo is None:
        _fail("profile_outside_validity")
    try:
        offset = now.utcoffset()
    except (ValueError, OverflowError):
        _fail("profile_outside_validity")
    if offset != timedelta(0):
        _fail("profile_outside_validity")
    try:
        raw = Path(path).read_bytes()
    except (OSError, TypeError, ValueError):
        raise ProfileError("invalid_agent_profile") from None
    profile = _parse(raw)
    enabled = _validate_profile(profile, binding, refs)
    local = read_local_config(environ)
    if (profile["mode"] != local.mode
            or profile["localPvzId"] != local.pvz_id
            or (local.agent_code is not None
                and profile["agentCode"] != local.agent_code)):
        _fail()
    _validity(profile, now)
    canonical = json.dumps(profile, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    revision = profile["configRevision"]
    _revision(revision, digest, previous_revision, previous_sha256,
              first_install)
    return VerifiedProfile(canonical, revision, digest, tuple(enabled))
