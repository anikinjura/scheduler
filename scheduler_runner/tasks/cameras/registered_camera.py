"""One registered camera operation over an existing bound SQLite queue."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from zoneinfo import ZoneInfo
import time

from ...agent.identity import Installation
from ...agent.enrollment import load_enrollment
from ...agent.registration import local_config_path
from ...agent.storage.sqlite_checks import safe_path
from ...utils.delivery.sender import Policy, Response, Sender
from . import camera_contract as contract
from .camera_amqp_transport import CameraAMQPTransport, _observed_ms
from .camera_sqlite_store import CameraStore
from .structured_scan import LocalCamera, scan_local_archive


def _now():
    return datetime.now(timezone.utc)


def _authorize(ini, operation):
    if not ini.is_absolute() or operation not in ("collect", "send"):
        raise ValueError("invalid camera operation")
    safe_path(ini)
    site = load_enrollment(_now(), environ={"PVZ_CONFIG_PATH": str(ini)})
    if site is None:
        return None
    if any(not c.name.startswith(("unv", "xiaomi")) or c.source != "local_archive"
           for c in site.cameras):
        raise ValueError("unsupported camera assignment")
    if site.local.mode == "test" and any(site.state_root not in c.root.parents for c in site.cameras):
        raise ValueError("test archives must stay inside the test installation")
    allowed = tuple(c for c in site.cameras if site.permits(
        operation, contract.STREAM, device=c.device, source=c.source))
    if not allowed or (operation == "send" and site.port is None):
        raise ValueError("operation unavailable")
    return site, allowed


def runner_task(name):
    operation = {"RegisteredCameraCollect": "collect", "RegisteredCameraSend": "send"}[name]
    ini = local_config_path()
    if _authorize(ini, operation) is None:
        return None
    return dict(name=name, user="operator", module="scheduler_runner.tasks.cameras.camera_agent",
                args=["registered", operation, "--ini", str(ini)], timeout=90)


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
    ini = local_config_path() if ini is None else ini
    settings = _authorize(ini, operation)
    if settings is None:
        return None
    site, allowed = settings
    binding, root = site.binding, site.state_root
    store = CameraStore(root / site.camera_db, state_root=root, mode=binding.mode,
                        agent_code=binding.agent_code, profile=contract.V1, refresh_ms=3600000)
    store.installation = Installation(binding.mode, binding.agent_code, site.local.pvz_id)
    with closing(store._connect(read_only=True)) as conn:
        store._verify(conn)

    def recheck():
        if _authorize(ini, operation) != settings:
            raise ValueError("registration changed")

    if operation == "collect":
        zone = timezone(timedelta(hours=3)) if binding.timezone == "Europe/Moscow" else ZoneInfo(binding.timezone)
        batch = scan_local_archive([LocalCamera(c.name, c.uid, c.name) for c in allowed],
                                   {c.name: c.root for c in allowed}, clock=_now, zone=zone)
        if batch.diagnostic:
            raise ValueError("scan unavailable")
        facts = [contract.normalize_check(check, agent_code=binding.agent_code,
            pickup_point_code=binding.pickup_point_code, expected_pvz=binding.pickup_point_code,
            device_code=c.device, expected_camera_id=c.name, source=c.source,
            valid_until=batch.observed + timedelta(hours=2))
            for c, check in zip(allowed, batch.checks, strict=True)]
        results = []
        for fact in facts:
            recheck()
            result = store.record(fact, now_ms=time.time_ns() // 1_000_000)
            results.append({"result": result.status, "messageId": result.message_id})
        return results[0] if len(results) == 1 else {"observations": results}

    profile = json.loads(site.profile.canonical)
    grants = [g for g in profile["grants"] if g["stream"] == contract.STREAM and g["send"]]
    assignments = [tuple(g["scope"][k] for k in contract.SCOPE) for g in grants]
    # Profile v1 guarantees one publisher and version per stream.
    grant = grants[0]
    secret = root / f'{grant["publisher"]}-v{grant["secretVersion"]}.secret'
    transport = CameraAMQPTransport(
        host="127.0.0.1", port=site.port, vhost=binding.vhost, exchange=binding.exchange,
        routing_key=grant["routingKey"], user=grant["publisher"], password=_password(secret),
        assignments=assignments, not_before_ms=_observed_ms(profile["issuedAt"]))

    def guard(db):
        # A claim is stream-wide. Never lease an older or foreign packet and
        # subsequently quarantine it because the current registration changed.
        for mid, key, version, revision, raw in db.execute(
                "SELECT message_id,camera_key,camera_schema_version,revision,payload FROM outbox "
                "WHERE stream=? AND state IN ('pending','leased')", (contract.STREAM,)):
            wire = json.loads(raw)
            canonical, wire_id = transport._validate(wire)
            if (version != 1 or canonical != raw or wire_id != mid or wire["entityKey"] != key
                    or wire["revision"] != revision
                    or _observed_ms(wire["observedAt"]) >= _observed_ms(profile["expiresAt"])):
                raise ValueError("unapproved camera backlog")
        recheck()

    def publish(body, *, timeout_ms):
        try:
            recheck()
        except (ValueError, OSError, KeyError, RuntimeError):
            return Response(403)
        return transport(body, timeout_ms=timeout_ms)

    store.before_claim = guard
    return Sender(store, publish, lambda: time.time_ns() // 1_000_000, policy=Policy(limit=1)).cycle()
