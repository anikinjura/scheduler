"""Read one administrator-provisioned INI and pinned registration. No runtime I/O."""
from dataclasses import dataclass
from pathlib import Path
import json
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from . import registration as reg
from .profile_contract import ProfileError, _code, _fail


@dataclass(frozen=True)
class Camera:
    name: str
    device: str
    source: str
    uid: str
    root: Path


@dataclass(frozen=True)
class Enrollment:
    binding: reg.LocalBinding
    local: reg.LocalConfig
    profile: reg.VerifiedProfile
    cameras: tuple[Camera, ...]
    state_root: Path
    edge_profile: str | None
    origin: str | None
    port: int | None
    camera_db: str

    def permits(self, operation, stream, *, device=None, source=None):
        """Exact device/source for cameras, device for Health, installation for Edge."""
        if operation not in ("collect", "send"):
            return False
        for grant in json.loads(self.profile.canonical)["grants"]:
            scope = grant["scope"]
            if (stream, device, source) == (grant["stream"], scope.get("deviceCode"), scope.get("source")):
                return grant[operation]
        return False


def _path(raw):
    path = Path(raw)
    if not path.is_absolute() or ".." in path.parts or "\x00" in raw:
        _fail("invalid_local_binding")
    return path


def load_enrollment(now, *, environ=None, origin=None):
    """None means disabled. Trust the installed INI, never pins supplied by the JSON.

    Pass the actual browser origin on Native Messaging calls. Credential references
    are (stream, publisher, secretVersion), not paths or secret material.
    """
    return from_ini(reg._read_ini(environ), now, origin=origin)


def from_ini(ini, now, *, origin=None):
    """Validate an already parsed trusted INI, including for offline diagnostics."""
    return _load(ini, now, origin, reg._verify)


def diagnostic_binding(ini, now):
    """Only queue coordinates and a denial reason leave the diagnostic path."""
    reason = None

    def identify(*args):
        nonlocal reason
        profile, verified = reg._identify(*args)
        if profile["state"] not in ("active", "revoked", "suspended") or now < reg._timestamp(profile["issuedAt"]):
            _fail()
        if profile["state"] != "active":
            reason = profile["state"]
        elif now >= reg._timestamp(profile["expiresAt"]):
            reason = "expired"
        return verified

    site = _load(ini, now, None, identify)
    if site is None:
        return None
    return site.binding, site.local.pvz_id, site.state_root, site.camera_db, site.edge_profile, reason


def _load(ini, now, origin, verify):
    sections = ini._sections  # no inherited DEFAULT values, especially enabled
    cfg = sections.get("AGENT", {})
    enabled = cfg.get("enabled", "false").lower()
    if enabled == "false":
        return None
    if enabled != "true":
        _fail("invalid_local_binding")
    try:
        local = reg.local_identity(ini.defaults())
        roots = sections.get("CAMERA_ROOTS", {})
        cameras = tuple(
            Camera(_code(name[7:]), _code(c["device"]), c["source"], _code(c["uid"]),
                   _path(roots[c["root"].lower()]))
            for name, c in sections.items() if name.startswith("CAMERA:"))
        pairs = frozenset((c.device, c.source) for c in cameras)
        if (len(pairs) != len(cameras)
                or len({c.name.casefold() for c in cameras}) != len(cameras)
                or len({(c.root, c.uid.casefold()) for c in cameras}) != len(cameras)):
            _fail("invalid_local_binding")
        health = sections["HEALTH"]["device"] if "HEALTH" in sections else None
        edge = "EDGE" in sections
        zone = cfg["timezone"]
        expected = profile_id = None
        if edge:
            expected = sections["EDGE"]["origin"]
            profile_id = _code(sections["EDGE"]["profile"])
            if zone != "Europe/Moscow" or not re.fullmatch(r"chrome-extension://[a-p]{32}/", expected):
                _fail("invalid_local_binding")
        if origin is not None and origin != expected:
            _fail("invalid_local_binding")
        binding = reg.LocalBinding(cfg["installation_id"], cfg["registration_id"], local.mode,
                                   local.agent_code, cfg["point"], cfg["vhost"], "pvz.telemetry",
                                   pairs, health, edge, zone)
        refs = {(name[11:], ref["publisher"], int(ref["secret_version"]))
                for name, ref in sections.items() if name.startswith("CREDENTIAL:")}
        revision, digest = int(cfg["revision"]), cfg["sha256"]
        verified = verify(_path(cfg["profile"]), binding, refs, now,
                               revision, digest, False, local)
        if (verified.revision, verified.sha256) != (revision, digest):
            _fail("profile_revision_conflict")
        if zone != "Europe/Moscow":  # Windows may lack the IANA database.
            ZoneInfo(zone)
        grants = json.loads(verified.canonical)["grants"]
        # The validator checked every grant against the local allowlist. Require
        # the converse too, including disabled grants and credential references.
        if len(grants) != len(cameras) + int(health is not None) + int(edge):
            _fail("invalid_local_binding")
        if refs != {(g["stream"], g["publisher"], g["secretVersion"]) for g in grants}:
            _fail("invalid_profile_reference")
        if cfg.get("host", "127.0.0.1") != "127.0.0.1":
            _fail("invalid_local_binding")
        port = int(cfg["port"]) if "port" in cfg else None
        camera_db = cfg.get("camera_db", "camera.sqlite")
        if (port is not None and not 1 <= port <= 65535) or camera_db not in ("camera.sqlite", "agent.sqlite"):
            _fail("invalid_local_binding")
        return Enrollment(binding, local, verified, cameras, _path(cfg["state_root"]), profile_id,
                          expected, port, camera_db)
    except ProfileError:
        raise
    except (KeyError, ValueError, ZoneInfoNotFoundError):
        raise ProfileError("invalid_local_binding") from None
