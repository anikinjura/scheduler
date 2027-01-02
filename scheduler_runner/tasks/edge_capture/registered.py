"""Registered Edge v5. No implicit registration, browser changes or broker calls."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import configparser
import hashlib
import json
import os
import tempfile
from pathlib import Path
import re
import time

from ...agent import registration as reg
from ...agent.enrollment import Enrollment, from_ini
from ...agent.storage.sqlite_checks import safe_path, check_integrity
from . import contract
from .ingress import Scope, Rejected, require, parse

HOST = "local.scheduler.edge_diagnostics_test"
DOCS = Path(__file__).resolve().parents[3] / "docs"


def _now():
    return datetime.now(timezone.utc)


def _windows():
    """Resolve current-user shell folders, not caller-provided environment paths."""
    import ctypes
    import winreg

    def folder(csidl):
        buf = ctypes.create_unicode_buffer(260)
        require(ctypes.windll.shell32.SHGetFolderPathW(None, csidl, None, 0, buf) == 0,
                "edge_windows_folder")
        return Path(buf.value)

    key = rf"Software\Microsoft\Edge\NativeMessagingHosts\{HOST}"
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, key) as handle:
        manifest, kind = winreg.QueryValueEx(handle, "")
        require(kind == winreg.REG_SZ, "edge_manifest")
    return folder(40), folder(28), Path(manifest)


def _browser(cfg, origin, operation):
    home, local, manifest = _windows()
    directory = cfg["directory"]
    require(home.is_absolute() and home == Path(cfg["windows_home"]) == home.resolve()
            and local == home / "AppData/Local" and local.resolve() == local
            and re.fullmatch(r"Default|Profile [1-9][0-9]*", directory), "edge_windows_folder")
    data = local / "Microsoft/Edge/User Data"
    index = data / "Local State"
    settings = data / directory / "Local Extension Settings" / origin.split("/")[2]
    require(index.resolve() == index and settings.resolve() == settings and settings.is_dir()
            and set(json.loads(index.read_bytes())["profile"]["info_cache"]) == {directory}
            and not any(p.name != directory and (p.name == "Default" or p.name.startswith("Profile "))
                        and p.is_dir() for p in data.iterdir()), "edge_browser_profile")
    require(manifest.is_absolute() and not manifest.anchor.startswith(("//", "\\")) and manifest.resolve() == manifest, "edge_manifest")
    safe_path(manifest)
    doc = parse(manifest.read_bytes(), 8192)
    require(doc["allowed_origins"] == [origin] and doc["name"] == HOST and doc["type"] == "stdio",
            "edge_manifest")
    exe = Path(doc["path"])
    require(exe.is_absolute() and exe == Path(cfg["host_path"]) and exe.resolve() == exe
            and not exe.anchor.startswith(("//", "\\")) and exe.suffix.lower() == ".exe", "edge_host")
    require(not (exe.parent / ("SEND_STOP" if operation == "send" else "HOST_STOP")).exists(),
            "edge_stopped")
    safe_path(exe)
    with exe.open("rb") as f:
        require(hashlib.file_digest(f, "sha256").hexdigest() == cfg["host_sha256"], "edge_host_hash")


@dataclass(frozen=True)
class Binding:
    site: Enrollment
    scope: Scope
    operation: str
    live_since: datetime
    settings: tuple

    def recheck(self):
        require(authorize(self.operation, self.site.origin) == self, "edge_registration_changed")


def authorize(operation, origin=None):
    try:
        path = reg.local_config_path()
        require(path.is_absolute() and path.resolve() == path, "edge_ini")
        safe_path(path)
        env = {"PVZ_CONFIG_PATH": str(path)}
        ini = reg._read_ini(env)
        cfg = ini._sections["EDGE"]
        site = from_ini(ini, _now(), origin=origin)
        require(site and site.local.mode == "production" and site.permits(operation, contract.STREAM),
                "edge_not_authorized")
        if operation == "send":
            require(cfg.get("broker_enabled") == "true" and site.port, "edge_send_disabled")
        _browser(cfg, site.origin, operation)
        scope = Scope(site.binding.agent_code, site.binding.pickup_point_code, site.edge_profile)
        return Binding(site, scope, operation, reg._timestamp(cfg["live_since"]), tuple(sorted(cfg.items())))
    except Rejected:
        raise
    except (configparser.Error, OSError, ValueError, ImportError, KeyError, TypeError, RuntimeError, AttributeError):
        raise Rejected("edge_test_scope_required") from None


def check(path, root, scope, origin, operation="collect"):
    require(type(origin) is str, "edge_test_scope_required")
    auth = authorize(operation, origin)
    require(Path(root) == auth.site.state_root and Path(path) == Path(root)/"edge.sqlite"
            and scope == auth.scope, "edge_binding_mismatch")
    return auth


def prepare():
    """Explicit fresh-file bootstrap, never reset an existing queue or state root."""
    from ..reports.kpi_contract import load_profile
    from ..reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
    from .store import migrate

    auth = authorize("collect")
    root = auth.site.state_root
    path = root / "edge.sqlite"
    require(not path.exists() and "previous_root" not in dict(auth.settings), "edge_exists")
    profile = load_profile(DOCS/"kpi-agent/contracts/profile-v1.json")
    writer = KPIStore(path, state_root=root, mode="production", agent_code=auth.scope.agent,
                      home_point=auth.site.local.pvz_id, profile=profile)
    migrate_camera_schema(writer, root / "edge-before-v2.sqlite")
    for version in (3, 4, 5):
        auth.recheck()
        migrate(writer, auth.scope, root / f"edge-before-v{version}.sqlite",
                target_version=version, origin=auth.site.origin)


def transfer():
    """Offline only. The trusted INI specifies the old, quiesced production root."""
    from ...agent.storage.shared_sqlite import SharedSQLiteStore
    from ...agent.storage.sqlite_backup import backup_and_verify, existing_target
    from .store import _edge_binding

    auth = authorize("collect")
    root = auth.site.state_root
    old = Path(dict(auth.settings)["previous_root"])
    target = root / "edge.sqlite"
    SharedSQLiteStore.validate_location(target, state_root=root)
    require(not existing_target(target), "edge_exists")
    source = SharedSQLiteStore(old / "edge.sqlite", state_root=old, mode="production",
                               agent_code=auth.scope.agent)
    with tempfile.TemporaryDirectory(dir=root) as tmp, source._write() as db:
        require(source._verify(db) == 5 and source._home(db) == auth.site.local.pvz_id,
                "edge_home_mismatch")
        _edge_binding(db, auth.scope)
        require(not db.execute("SELECT 1 FROM outbox WHERE state='leased' LIMIT 1").fetchone(),
                "source_leased")
        check_integrity(db)
        tables = [row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
        require(all(re.fullmatch(r"[a-z_]+", name) for name in tables), "edge_schema")
        staged = Path(tmp) / "edge.sqlite"
        backup_and_verify(staged, db, reader=lambda: source._connect(read_only=True),
                          expected_version=5, read_version=source._verify, tables=tables, error=Rejected)
        auth.recheck()
        require(not existing_target(target), "edge_exists")
        # Same volume, exclusive publication. TemporaryDirectory unlinks the staging name.
        if os.name == "nt":
            staged.rename(target)
        else:
            os.link(staged, target)


def runner_task(name):
    if reg._read_ini(None)._sections.get("AGENT", {}).get("enabled", "false").lower() == "false":
        return None
    authorize("collect")
    return dict(name=name, user="operator", module="scheduler_runner.tasks.edge_capture.manage",
                args=["registered", "catch-up"], timeout=120)


def open_registered(operation, origin=None):
    from .outgoing import SummaryStore
    auth = authorize(operation, origin)
    root = auth.site.state_root
    store = SummaryStore(root/"edge.sqlite", state_root=root, mode="production",
                         scope=auth.scope, origin=auth.site.origin, operation=operation)
    require(store.auth == auth, "edge_registration_changed")
    return store


def run(action, *, confirm=False):
    if action == "transfer":
        transfer()
        return {"status": "transferred"}
    if action == "prepare":
        prepare()
        return {"status": "prepared"}
    if action == "catch-up":
        store = open_registered("collect")
        profile = contract.load_profile(DOCS/"edge-sqlite/fixtures/profile-v1.json")
        results = store.build_due(profile)
        return {"queued": sum(row["status"] == "queued" for row in results)}
    require(action == "send" and confirm, "edge_send_disabled")
    from ...agent.credentials import publisher_password
    from ...utils.delivery.sender import Policy, Response, Sender
    from .amqp_transport import EdgeAMQPTransport

    store = open_registered("send")
    site = store.auth.site
    profile = contract.load_profile(DOCS/"edge-sqlite/fixtures/profile-v1.json")
    registration = json.loads(site.profile.canonical)
    grant, = (g for g in registration["grants"] if g["stream"] == contract.STREAM)
    secret = site.state_root / f'{grant["publisher"]}-v{grant["secretVersion"]}.secret'
    transport = EdgeAMQPTransport(host="127.0.0.1", port=site.port, vhost=site.binding.vhost,
        exchange=site.binding.exchange, user=grant["publisher"], password=publisher_password(secret),
        profile=profile, scope=store.scope)

    def guard(db):
        store._verify(db)
        for mid, key, revision, version, raw in db.execute(
                "SELECT message_id,edge_key,revision,edge_schema_version,payload FROM outbox "
                "WHERE stream=? AND state IN ('pending','leased')", (contract.STREAM,)):
            wire = parse(raw, 8192)
            require(version == 1 and transport._validate(wire) == (raw, mid)
                    and (wire["entityKey"], wire["revision"]) == (key, revision)
                    and datetime.fromisoformat(wire["windowEndUtc"]) + timedelta(minutes=5) <= _now(),
                    "edge_backlog_mismatch")
        store.auth.recheck()

    def publish(body, *, timeout_ms):
        try:
            store.auth.recheck()
        except Rejected:
            return Response(403)
        return transport(body, timeout_ms=timeout_ms)

    store.queue.before_claim = guard
    return Sender(store.queue, publish, lambda: time.time_ns()//1_000_000, policy=Policy(limit=1)).cycle()
