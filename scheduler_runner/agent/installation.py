"""Offline provisioner for a stopped installation. No collection or publishing."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3

from . import registration
from .credentials import publisher_password
from .enrollment import from_ini
from .paths import local_path
from .storage.shared_sqlite import SharedSQLiteStore
from .storage.sqlite_backup import backup_and_verify, existing_target
from .storage.sqlite_checks import check_integrity, safe_path
from ..tasks.reports.kpi_contract import load_profile
from ..tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
from ..tasks.system.health_store import HealthStore
from ..tasks.edge_capture import registered


def require(ok, code):
    if not ok:
        raise ValueError(code)


def settings(*, offline=True):
    path = registration.local_config_path()
    safe_path(path)
    require(path.is_absolute() and path.resolve() == path, "ini")
    ini = registration._read_ini(None)
    site = from_ini(ini, datetime.now(timezone.utc))
    require(site and site.cameras and site.binding.health_device, "registration_required")
    require(site.state_root.resolve() == site.state_root and site.state_root.is_dir()
            and not site.state_root.is_relative_to(registered.DOCS.parent), "external_state_required")
    require(all(c.name.startswith(("unv", "xiaomi")) and c.source == "local_archive"
                for c in site.cameras), "unsupported_camera")
    require(all(site.local.mode != "test" or site.state_root in c.root.parents
                for c in site.cameras), "test_archive")
    edge = ini._sections.get("EDGE", {})
    if site.binding.edge:
        allowed = ("false",) if offline else ("false", "true")
        require(site.local.mode == "production" and edge.get("broker_enabled") in allowed,
                "edge_requires_production_and_local_only")
    grants = json.loads(site.profile.canonical)["grants"]
    secrets = set()
    for g in grants:
        if g["send"] and g["stream"] != "edge_capture_diagnostics":
            require(site.port, "missing_port")
            secrets.add(site.state_root / f'{g["publisher"]}-v{g["secretVersion"]}.secret')
    return ini, site, sorted(secrets)


def _tasks(site, shadow):
    # S1 has matched each grant to a local assignment. One target per operation,
    # even when several cameras permit it. Edge publishing stays manual.
    names = set()
    for grant in json.loads(site.profile.canonical)["grants"]:
        if grant["stream"] == "edge_capture_diagnostics":
            if grant["collect"]:
                names.add("RegisteredEdgeCatchUp")
            continue
        prefix = {"technical_state": "RegisteredCamera", "windows_health": "RegisteredHealth"}[grant["stream"]]
        for op in ("collect", "send"):
            if grant[op]:
                names.add(prefix + op.title())
    if shadow:
        names.add("WebDAVShadowCopy")
    return sorted(names)


def _health(site, path, create=False):
    b = site.binding
    return HealthStore(path, root=path.parent, mode=b.mode, pvz=site.local.pvz_id,
                       agent=b.agent_code, point=b.pickup_point_code, device=b.health_device,
                       create=create)


def _common(site, path):
    return SharedSQLiteStore(path, state_root=path.parent, mode=site.binding.mode,
                             agent_code=site.binding.agent_code)


def _check(db, site, name):
    if name != "health.sqlite":  # HealthStore._verify checks the complete binding.
        require(SharedSQLiteStore._home(db) == site.local.pvz_id, "missing_or_foreign_home")
        if name == "edge.sqlite":
            require([tuple(r) for r in db.execute("SELECT id,point,profile FROM edge_binding LIMIT 2")]
                    == [(1, site.binding.pickup_point_code, site.edge_profile)], "edge_binding")
        else:
            allowed = {(c.device, c.source) for c in site.cameras}
            for raw, in db.execute("SELECT payload FROM outbox WHERE stream='technical_state'"):
                msg = json.loads(raw)
                require(msg["agentCode"] == site.binding.agent_code and
                        msg["pickupPointCode"] == site.binding.pickup_point_code and
                        (msg["deviceCode"], msg["source"]) in allowed, "camera_scope")
    check_integrity(db)


def _open(site, path):
    health = path.name == "health.sqlite"
    store = _health(site, path) if health else _common(site, path)
    expected = 1 if health else 5 if path.name == "edge.sqlite" else 2

    def verify(db):
        store._verify(db)
        require(db.execute("PRAGMA user_version").fetchone()[0] == expected, "version")
        _check(db, site, path.name)
        return expected

    def reader():
        return sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=1)

    # Finish offline inspection on a normal connection. A final mode=ro
    # connection can leave empty WAL/SHM files on Windows and mask the queue.
    # No DML or manual sidecar removal.
    with store._write() as db:
        verify(db)
        counts = dict(db.execute("SELECT state,count(*) FROM outbox GROUP BY state"))
    return store, reader, verify, expected, counts


def _copy(site, source, target):
    store, reader, verify, version, _ = _open(site, source)
    with store._write() as db:
        verify(db)
        require(not db.execute("SELECT 1 FROM outbox WHERE state='leased' LIMIT 1").fetchone(),
                "source_leased")
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
        require(all(re.fullmatch("[a-z_0-9]+", t) for t in tables), "schema")
        backup_and_verify(target, db, reader=reader, read_version=verify, expected_version=version,
                          tables=tables, error=ValueError)


def provision(action, previous=None):
    ini, site, secrets = settings()
    for secret in secrets:
        publisher_password(secret)
    root = site.state_root
    names = [site.camera_db, "health.sqlite"]
    if site.binding.edge:
        require(registered.authorize("collect").site == site, "edge_registration")
        names.append("edge.sqlite")
    targets = [local_path(root, root / name) for name in names]
    exists = [existing_target(p) for p in targets]
    if any(exists):
        require(all(p.is_file() for p in targets), "partial_installation")
        # A repeat never reimports a stale source, even if its queue has changed.
    elif action == "fresh":
        require(not previous and "previous_root" not in ini._sections.get("EDGE", {})
                and not any(root.glob("*.sqlite*")), "not_empty")
        writer = KPIStore(targets[0], state_root=root, mode=site.local.mode,
                          agent_code=site.binding.agent_code, home_point=site.local.pvz_id,
                          profile=load_profile(registered.DOCS/"kpi-agent/contracts/profile-v1.json"))
        migrate_camera_schema(writer, root/"camera-before-v2.sqlite")
        _health(site, targets[1], create=True)
        if site.binding.edge:
            registered.prepare()
    elif action == "copy":
        require(previous and previous != root, "previous_required")
        sources = [previous / p.name for p in targets[:2]]
        if site.binding.edge:
            sources.append(Path(ini._sections["EDGE"]["previous_root"])/"edge.sqlite")
        # Check all bindings before publishing even the first copy.
        for src in sources:
            *_, counts = _open(site, src)
            require(not counts.get("leased"), "source_leased")
        for src, dst in zip(sources[:2], targets[:2]):
            _copy(site, src, dst)
        if site.binding.edge:
            registered.transfer()
    else:
        raise ValueError("existing_state_required")
    return {p.name: _open(site, p)[-1] for p in targets}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("plan", "fresh", "copy", "check"))
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--offline", action="store_true", help="preflight before preparing Host and databases")
    args = parser.parse_args()
    try:
        if args.action == "plan":
            ini, site, secrets = settings(offline=args.offline)
            edge = ini._sections.get("EDGE", {})
            web = ini._sections.get("WEBDAV_COPY", {})
            shadow = web.get("enabled", "").lower() == "true" and web.get("mode") == "shadow"
            result = dict(tasks=_tasks(site, shadow), state=str(site.state_root), profile=ini._sections["AGENT"]["profile"],
                          camera=site.camera_db, secrets=list(map(str, secrets)), origin=site.origin,
                          home=edge.get("windows_home"), host=edge.get("host_path"),
                          sha=edge.get("host_sha256"), web=shadow,
                          config=web.get("config"), rclone=web.get("rclone"))
        else:
            result = provision(args.action, args.previous)
        print(json.dumps(result, sort_keys=True))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, sqlite3.Error) as exc:
        print("Installation blocked:", type(exc).__name__)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
