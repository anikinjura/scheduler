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
import os
from pathlib import Path
import re

DEFAULT_CONFIG_PATH = r"C:\tools\pvz_config.ini"
from .profile_contract import (MAX_VERSION, CODE, TEST_DURATION, CAMERA_SOURCES,
                               PLACEHOLDERS, ProfileError, ROUTES, _code, _local_name,
                               _fail, _timestamp, parse_profile, encode_profile)
SHA256 = re.compile(r"[0-9a-f]{64}")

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


def _validate_profile(profile, binding, refs):
    if (profile["timezone"] != binding.timezone
            or profile["installationId"] != binding.installation_id
            or profile["registrationId"] != binding.registration_id
            or profile["mode"] != binding.mode
            or profile["agentCode"] != binding.agent_code
            or profile["pickupPointCode"] != binding.pickup_point_code
            or profile["vhost"] != binding.vhost
            or profile["exchange"] != binding.exchange):
        _fail()
    enabled = []
    for grant in profile["grants"]:
        stream, scope = grant["stream"], grant["scope"]
        if stream == "technical_state" and (scope["deviceCode"], scope["source"]) not in binding.cameras:
            _fail()
        if stream == "windows_health" and scope["deviceCode"] != binding.health_device:
            _fail()
        if stream == "edge_capture_diagnostics" and not binding.edge:
            _fail()
        if (stream, grant["publisher"], grant["secretVersion"]) not in refs:
            _fail()
        if (grant["collect"] or grant["send"]) and stream not in enabled:
            enabled.append(stream)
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
    return local_identity(_read_ini(environ).defaults())


def _read_ini(environ):
    try:
        text = local_config_path(environ).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError, ValueError):
        raise ProfileError("invalid_local_binding") from None
    parser = ConfigParser(interpolation=None)
    try:
        parser.read_string(text)
    except ParserError:
        raise ProfileError("invalid_local_binding") from None
    return parser


def local_identity(defaults):
    """Validate explicit local identity from an already parsed INI."""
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
    return _verify(path, binding, refs, now, previous_revision, previous_sha256,
                   first_install, read_local_config(environ))


def _verify(path, binding, refs, now, previous_revision, previous_sha256,
            first_install, local):
    profile, verified = _identify(path, binding, refs, now, previous_revision, previous_sha256,
                                  first_install, local)
    if profile["state"] != "active":
        _fail()
    _validity(profile, now)
    return verified


def _identify(path, binding, refs, now, previous_revision, previous_sha256, first_install, local):
    """Identity and canonical pin only. Does not authorize any operation."""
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
    profile = parse_profile(raw)
    enabled = _validate_profile(profile, binding, refs)
    if (profile["mode"] != local.mode
            or profile["localPvzId"] != local.pvz_id
            or (local.agent_code is not None
                and profile["agentCode"] != local.agent_code)):
        _fail()
    canonical = encode_profile(profile)
    digest = hashlib.sha256(canonical).hexdigest()
    revision = profile["configRevision"]
    _revision(revision, digest, previous_revision, previous_sha256,
              first_install)
    return profile, VerifiedProfile(canonical, revision, digest, tuple(enabled))
