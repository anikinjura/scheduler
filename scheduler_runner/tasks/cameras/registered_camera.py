"""One local-archive grant in a dedicated temporary test installation."""
from configparser import ConfigParser, Error as IniError
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile
import time

from ...agent.identity import Installation
from ...agent.registration import LocalBinding, load_profile, local_identity
from ...agent.storage.sqlite_checks import safe_path
from ...utils.delivery.sender import Policy, Response, Sender
from . import camera_contract as contract
from .camera_amqp_transport import CameraAMQPTransport
from .camera_sqlite_store import CameraStore
from .structured_scan import LocalCamera, scan_local_archive


def _now():
    return datetime.now(timezone.utc)


def _authorize(ini, operation):
    safe_path(ini)
    config = ConfigParser(interpolation=None)
    with ini.open(encoding="utf-8") as file:
        config.read_file(file)
    site = local_identity(config.defaults())
    if site.mode != "test" or not site.agent_code or operation not in ("collect", "send"):
        raise ValueError("explicit test registration required")
    cfg = config._sections["CAMERA_AMQP"]
    device = cfg["device"]
    binding = LocalBinding(cfg["installation_id"], cfg["registration_id"], site.mode,
                           site.agent_code, cfg["point"], cfg["vhost"], "pvz.telemetry",
                           cameras=frozenset({(device, "local_archive")}))
    refs = {(contract.STREAM, cfg["publisher"], int(cfg["secret_version"]))}
    path = ini.with_name("registration.json")
    safe_path(path)
    verified = load_profile(path, binding, refs, _now(),
                            previous_revision=int(cfg["revision"]), previous_sha256=cfg["sha256"],
                            environ={"PVZ_CONFIG_PATH": str(ini)})
    # A new revision needs explicit local acceptance, including its secret reference.
    if verified.revision != int(cfg["revision"]) or verified.sha256 != cfg["sha256"]:
        raise ValueError("unapproved revision")
    profile = json.loads(verified.canonical)
    grant, = profile["grants"]
    if not grant[operation]:
        raise ValueError("operation disabled")
    return cfg, profile, grant


def _password(path):
    safe_path(path)
    if os.name == "posix" and path.stat().st_mode & 0o077:
        raise ValueError("private secret file required")
    with path.open(encoding="utf-8") as file:
        password = file.read(4097).rstrip("\r\n")
    if not 0 < len(password) <= 4096 or not password.isprintable():
        raise ValueError("invalid secret")
    return password


def run(ini, operation):
    root = ini.parent
    temp = Path(tempfile.gettempdir()).resolve()
    if not ini.is_absolute() or temp not in root.parents:
        raise ValueError("dedicated test directory required")
    _, db = CameraStore.validate_location(root / "agent.sqlite", state_root=root)
    settings = _authorize(ini, operation)
    cfg, profile, grant = settings
    scope = grant["scope"]
    store = CameraStore(db, state_root=root, mode="test", agent_code=scope["agentCode"],
                        profile=contract.V1, refresh_ms=3600000)
    # SharedSQLiteStore verifies this local binding again under each write lock.
    # The external pickupPointCode belongs to the grant and the wire message.
    store.installation = Installation(profile["mode"], profile["agentCode"], profile["localPvzId"])
    assignment = tuple(scope[key] for key in contract.SCOPE)
    with closing(store._connect(read_only=True)) as conn:
        store._verify(conn)
        # A camera claim is stream-wide. Reject a mixed backlog before taking any lease.
        if operation == "send" and conn.execute(
                "SELECT 1 FROM outbox WHERE stream=? AND state IN ('pending','leased') "
                "AND (camera_key IS NOT ? OR camera_schema_version IS NOT 1) LIMIT 1",
                (contract.STREAM, ":".join(assignment))).fetchone():
            raise ValueError("unapproved camera backlog")

    if operation == "collect":
        camera = LocalCamera(cfg["camera_id"], cfg["uid"])
        if not camera.camera_id.startswith(("unv", "xiaomi")) or not contract.CODE.fullmatch(camera.uid):
            raise ValueError("invalid camera")
        batch = scan_local_archive([camera], {"default": root / "archives"}, clock=_now,
                                   zone=timezone(timedelta(hours=3)))
        if batch.diagnostic:
            raise ValueError("scan unavailable")
        check, = batch.checks
        fact = contract.normalize_check(check, agent_code=scope["agentCode"],
            pickup_point_code=scope["pickupPointCode"], expected_pvz=cfg["point"],
            device_code=cfg["device"], expected_camera_id=camera.camera_id,
            source=scope["source"], valid_until=batch.observed + timedelta(hours=2))
        if _authorize(ini, operation) != settings:
            raise ValueError("registration changed")
        result = store.record(fact, now_ms=time.time_ns() // 1_000_000)
        return {"result": result.status, "messageId": result.message_id}

    secret = root / f'{grant["publisher"]}-v{grant["secretVersion"]}.secret'
    transport = CameraAMQPTransport(
        host="127.0.0.1", port=int(cfg["port"]), vhost=profile["vhost"], exchange=profile["exchange"],
        routing_key=grant["routingKey"], user=grant["publisher"], password=_password(secret),
        assignments=[assignment], not_before_ms=int(datetime.fromisoformat(
            profile["issuedAt"].replace("Z", "+00:00")).timestamp()) * 1000)

    def publish(body, *, timeout_ms):
        try:
            if _authorize(ini, "send") != settings:
                return Response(403)
        except (ValueError, OSError, KeyError, IniError, RuntimeError):
            return Response(403)
        return transport(body, timeout_ms=timeout_ms)

    if _authorize(ini, "send") != settings:
        raise ValueError("registration changed")
    return Sender(store, publish, lambda: time.time_ns() // 1_000_000, policy=Policy(limit=1)).cycle()
