"""Explicit local camera collection and test-only one-shot delivery over SQLite v2."""
import argparse
from collections import Counter
from configparser import ConfigParser, Error as INIError
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import sqlite3
import tempfile
import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from . import camera_contract as contract
from .camera_sqlite_store import CameraStore
from .structured_scan import LocalCamera, scan_local_archive
from ...utils.delivery.https_transport import LoopbackTransport, validate_url
from ...utils.delivery.sender import Sender

CAMERA_ROUTE = "/camera/ingest"


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _json(path):
    with Path(path).open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ValueError("configuration too large")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs)


def _identity(path):
    cfg = ConfigParser(interpolation=None)
    with Path(path).open(encoding="utf-8") as file:
        cfg.read_file(file)
    mode, local = (cfg.defaults().get(key) for key in ("env_mode", "pvz_id"))
    if mode not in ("test", "production") or not local or local.upper() == "UNKNOWN":
        raise ValueError("missing explicit local identity")
    return mode, local


def _code(value):
    return type(value) is str and contract.CODE.fullmatch(value) is not None


def _within(path, root):
    return path != root and path.is_relative_to(root)


def _manifest(file, mode, local, state_root):
    spec = _json(file)
    if type(spec) is not dict or set(spec) != {
        "mode", "localPvz", "pickupPointCode", "agentCode", "timezone", "roots", "cameras",
        "profileVersion", "minFiles", "validityMs", "refreshMs",
    }:
        raise ValueError("unexpected camera configuration")
    if (spec["mode"] != mode or spec["localPvz"] != local or
            not all(_code(spec[k]) for k in ("agentCode", "pickupPointCode"))):
        raise ValueError("local identity mismatch")
    if not all(type(spec[k]) is int and spec[k] > 0 for k in
               ("profileVersion", "minFiles", "validityMs", "refreshMs")):
        raise ValueError("invalid limits")
    if not spec["refreshMs"] < spec["validityMs"] <= 48 * 3600000:
        raise ValueError("invalid validity horizon")
    zone_name = spec["timezone"]
    if re.fullmatch(r"[+-](?:0[0-9]|1[0-4]):[0-5][0-9]", zone_name):
        offset = timedelta(hours=int(zone_name[1:3]), minutes=int(zone_name[4:6]))
        if offset > timedelta(hours=14):
            raise ValueError("invalid UTC offset")
        zone = timezone(offset if zone_name.startswith("+") else -offset)
    else:
        zone = ZoneInfo(zone_name)
    if type(spec["roots"]) is not dict or not spec["roots"] or not all(_code(key) for key in spec["roots"]):
        raise ValueError("invalid camera roots")
    roots = {key: Path(value) for key, value in spec["roots"].items()}
    if any(not p.is_absolute() or ".." in p.parts for p in roots.values()):
        raise ValueError("invalid physical layout")
    # Require synthetic test roots below this isolated state root, never real
    # mapped D/O. Lexical check anticipates S1 rejecting link/junction ancestors.
    if mode == "test" and any(not _within(p, state_root/"archives") for p in roots.values()):
        raise ValueError("test archives must stay under state root")
    devices = {}
    cameras = []
    if type(spec["cameras"]) is not list or not spec["cameras"]:
        raise ValueError("missing camera scope")
    for item in spec["cameras"]:
        if type(item) is not dict or set(item) != {"cameraId", "uid", "rootKey", "deviceCode"}:
            raise ValueError("invalid camera scope")
        cid, device, uid, root_key = (item[k] for k in ("cameraId", "deviceCode", "uid", "rootKey"))
        if (not _code(cid) or not cid.startswith(("unv", "xiaomi")) or not _code(device) or
                not _code(uid) or uid in (".", "..") or root_key not in roots or
                cid in devices or device in devices.values()):
            raise ValueError("invalid or duplicate camera binding")
        devices[cid] = device
        cameras.append(LocalCamera(cid, uid, root_key))
    return spec, zone, roots, cameras, devices


def _token_file(path):
    with Path(path).open(encoding="ascii") as file:
        token = file.read(258).strip()
    if not re.fullmatch(r"[A-Za-z0-9._~-]{16,256}", token):
        raise ValueError("invalid route token")
    return token


def _route(file, root):
    route = _json(file)
    if type(route) is not dict or set(route) != {"url", "tokenFile", "trustFile"}:
        raise ValueError("invalid camera route")
    validate_url(route["url"], route=CAMERA_ROUTE)
    trust, token = (Path(route[k]) for k in ("trustFile", "tokenFile"))
    if any(not p.is_absolute() or not p.is_file() or not _within(p.resolve(), root)
           for p in (trust, token)):
        raise ValueError("route assets must be inside isolated state root")
    return route["url"], _token_file(token), str(trust)


def _emit(status, **fields):
    print(json.dumps({"status": status, **fields}, sort_keys=True, ensure_ascii=True))


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    for action, extra in (("collect", "profile"), ("send", "route")):
        sub = subs.add_parser(action)
        for arg in ("ini", "manifest", "state-root", "db", extra):
            sub.add_argument("--" + arg, required=True)
    registered = subs.add_parser("registered", help="registered cameras, existing SQLite")
    registered.add_argument("operation", choices=("collect", "send"))
    registered.add_argument("--ini", type=Path)
    registered.add_argument("--detailed_logs", action="store_true")
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    if args.action == "registered":
        from .registered_camera import run
        try:
            result = run(args.ini, args.operation)
        except (ValueError, KeyError, OSError, INIError, sqlite3.Error, ImportError, RuntimeError):
            _emit("rejected", reason="registered_camera_unavailable")
            return 2
        if result is None:
            _emit("disabled")
            return 0
        _emit("collected" if args.operation == "collect" else "cycle", **result)
        return int(bool(result.get("paused") or result.get("pending") or result.get("stale_settlement")))
    inputs = (args.ini, args.manifest, args.profile if args.action == "collect" else args.route)
    try:
        if any(not Path(p).is_absolute() for p in inputs):
            raise ValueError("use absolute configuration paths")
        mode, local = _identity(args.ini)
        # Production send stops before reading route credentials or opening SQLite/TLS.
        if args.action == "send" and mode != "test":
            raise ValueError("test-only camera sending")
        root, db = CameraStore.validate_location(args.db, state_root=args.state_root)
        if mode == "test" and not _within(root, Path(tempfile.gettempdir()).resolve()):
            raise ValueError("use a dedicated temporary test state root")
        spec, zone, roots, cameras, devices = _manifest(args.manifest, mode, local, root)
        if args.action == "collect":
            profile = contract.load_profile(args.profile)
            if profile.schema_version != spec["profileVersion"]:
                raise ValueError("profile version not enabled in manifest")
        else:
            route = _route(args.route, root)
            profile = None
    except (ValueError, OSError, INIError, ZoneInfoNotFoundError, TypeError, RecursionError):
        _emit("rejected", reason="invalid_camera_configuration")
        return 2
    try:
        store = CameraStore(db, state_root=root, mode=mode, agent_code=spec["agentCode"],
                            profile=profile, refresh_ms=spec["refreshMs"])
        if args.action == "send":
            transport = LoopbackTransport(*route, route=CAMERA_ROUTE)
            _emit("cycle", **Sender(store, transport, lambda: time.time_ns() // 1_000_000).cycle())
            return 0
        batch = scan_local_archive(cameras, roots, clock=lambda: datetime.now(timezone.utc), zone=zone,
                                   min_files=spec["minFiles"])
        if batch.diagnostic:
            _emit("diagnostic", reason=batch.diagnostic.reason)
            return 1
        counts = Counter()
        for check in batch.checks:
            fact = contract.normalize_check(check, agent_code=spec["agentCode"],
                pickup_point_code=spec["pickupPointCode"], expected_pvz=spec["pickupPointCode"],
                device_code=devices[check.camera_id], expected_camera_id=check.camera_id,
                source="local_archive",
                valid_until=batch.observed + timedelta(milliseconds=spec["validityMs"]))
            outcome = store.record(fact, now_ms=time.time_ns() // 1_000_000)
            counts[outcome.status] += 1
        _emit("collected", observations=len(batch.checks), **counts)
        return 0
    except (ValueError, OSError, sqlite3.Error, RuntimeError):
        _emit("error", reason="camera_operation_failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
