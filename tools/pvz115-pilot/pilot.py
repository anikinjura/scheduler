"""Short-lived local-only pilot; never invokes a legacy runner or sender."""
from __future__ import annotations

import argparse
import configparser
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import platform
import re
import shutil
import sqlite3
import subprocess
import sys

REPO = Path(__file__).resolve().parents[2]
BASE = "91e134a00c74db6bce92fa27047cc6f79df1f031"
LIVE_INI = Path(r"C:\tools\pvz_config.ini")
POINT = "PVZ-115"
LIMIT_ROWS = 2000
LIMIT_BYTES = 100 * 1024**2
MIN_FREE = 1024**3
DOMAINS = {
    "health": ("scheduler_runner.tasks.system.health_agent", "health.sqlite", "docs/health-agent/contracts/profile-v1.json", 210),
    "camera": ("scheduler_runner.tasks.cameras.camera_agent", "camera.sqlite", "docs/camera-agent/contracts/profile-v1.json", 60),
    "cloud": ("scheduler_runner.tasks.cameras.cloud_agent", "operations.sqlite", "docs/pvz-operations/profiles/cloud-v1.json", 40),
}


def utc_now():
    return datetime.now(timezone.utc)


def read_json(path):
    with path.open(encoding="utf-8") as file:
        return json.load(file)


def write_json_new(path, value):
    with path.open("x", encoding="utf-8") as file:
        json.dump(value, file, ensure_ascii=False, indent=2)
        file.write("\n")


def validate_pvz(pvz):
    # Exact configured value must be independently verified by the operator.
    if not re.fullmatch(r"(?:[^\W_][\w.-]*[_-])?115", pvz, re.UNICODE):
        raise ValueError("not_explicit_pvz_115")


def live_identity(path=LIVE_INI):
    cfg = configparser.ConfigParser(interpolation=None)
    with path.open(encoding="utf-8-sig") as file:
        cfg.read_file(file)
    mode, pvz = cfg.defaults().get("env_mode"), cfg.defaults().get("pvz_id")
    if mode != "production" or not isinstance(pvz, str):
        raise ValueError("production_identity_required")
    validate_pvz(pvz)
    return pvz


def local_root(root):
    root = Path(root)
    if not root.is_absolute() or root.resolve() != root or root in REPO.parents or root == REPO or REPO in root.parents:
        raise ValueError("isolated_absolute_root_required")
    if sys.platform == "win32" and root.drive.casefold() != "c:":
        raise ValueError("use_local_c_drive")
    for p in (root, *root.parents):
        if p.exists() and (p.is_symlink() or getattr(p.lstat(), "st_file_attributes", 0) & 0x400):
            raise ValueError("aliased_root")
    return root


def git_output(*args):
    return subprocess.run(["git", *args], cwd=REPO, capture_output=True, text=True,
                          timeout=5, check=True).stdout.strip()


def check_repo(expected):
    # The published SHA cannot be embedded in the commit that defines this file.
    # The operator supplies the SHA from the deployment issue; it is pinned in
    # the state configuration and checked on every subsequent invocation.
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{40}", expected):
        raise ValueError("invalid_pilot_commit")
    if git_output("rev-parse", "HEAD") != expected or git_output("rev-parse", "HEAD^") != BASE:
        raise ValueError("wrong_pinned_revision")
    changed = git_output("diff", "--name-only", BASE, expected).splitlines()
    if not changed or any(not path.startswith("tools/pvz115-pilot/") for path in changed):
        raise ValueError("unexpected_pilot_changes")
    if subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=REPO, timeout=10).returncode:
        raise ValueError("tracked_checkout_modified")


def make_config(root, pvz, host, agent, *, commit, now=None):
    validate_pvz(pvz)
    if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("invalid_pilot_commit")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}", agent):
        raise ValueError("invalid_agent_code")
    if not host or any(ord(x)<32 for x in host):
        raise ValueError("invalid_host")
    root.mkdir(exist_ok=False, parents=False)
    now = now or utc_now()
    settings = {"mode": "production", "pvz": pvz, "host": host, "agent": agent,
                "point": POINT, "device": "pvz115-pc", "commit": commit, "expires": (now+timedelta(hours=72)).isoformat()}
    write_json_new(root / "pilot.json", settings)
    cfg = configparser.ConfigParser(interpolation=None)
    cfg["DEFAULT"] = {"ENV_MODE": "production", "PVZ_ID": pvz, "AGENT_CODE": agent}
    cfg["HEALTH"] = {"agent":agent, "point":POINT, "device":settings["device"], "timezone":"+03:00"}
    with (root / "pilot.ini").open("x", encoding="utf-8") as file:
        cfg.write(file)
    return settings


def load_settings(root, pvz, host, *, now=None, run=False):
    s = read_json(root / "pilot.json")
    if (set(s) != {"mode", "pvz", "host", "agent", "point", "device", "commit", "expires"} or s["mode"] != "production"
            or s["pvz"] != pvz or s["host"].casefold() != host.casefold() or s["point"] != POINT
            or s["device"] != "pvz115-pc"):
        raise ValueError("pilot_identity_mismatch")
    validate_pvz(s["pvz"])
    if not isinstance(s["commit"], str) or not re.fullmatch(r"[0-9a-f]{40}", s["commit"]):
        raise ValueError("invalid_pilot_commit")
    cfg = configparser.ConfigParser(interpolation=None)
    with (root / "pilot.ini").open(encoding="utf-8") as file:
        cfg.read_file(file)
    if (cfg.defaults() != {"env_mode":"production", "pvz_id":pvz, "agent_code":s["agent"]}
            or dict(cfg._sections.get("HEALTH", {})) != {"agent":s["agent"],"point":POINT,"device":s["device"],"timezone":"+03:00"}):
        raise ValueError("pilot_ini_mismatch")
    expiry = datetime.fromisoformat(s["expires"])
    if run and ((now or utc_now()) >= expiry or (root/"STOP").exists()):
        raise ValueError("pilot_stopped_or_expired")
    return s


def db_status(root, name):
    p = root / name
    size = 0
    for suffix in ("", "-wal", "-shm", "-journal"):
        f = root / (name+suffix)
        if f.exists():
            info = f.lstat()
            if not f.is_file() or f.is_symlink() or info.st_nlink!=1 or getattr(info,"st_file_attributes",0)&0x400:
                raise ValueError("unsafe_db_file")
            size += info.st_size
            if not p.exists():
                raise ValueError("orphaned_sidecar")
    if not p.exists():
        return {"exists":False,"bytes":0,"queue":{},"attempts":0}
    with closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
        queue = dict(db.execute("SELECT state,count(*) FROM outbox GROUP BY state"))
        attempts = db.execute("SELECT coalesce(sum(attempts),0) FROM outbox").fetchone()[0]
        version = db.execute("PRAGMA user_version").fetchone()[0]
    return {"exists":True,"bytes":size,"queue":queue,"attempts":attempts,"schema":version}


def enforce_capacity(root, name):
    s = db_status(root, name)
    if (s["bytes"] >= LIMIT_BYTES or sum(s["queue"].values()) >= LIMIT_ROWS
            or s["attempts"] or set(s["queue"])-{"pending"} or shutil.disk_usage(root).free < MIN_FREE):
        raise ValueError("pilot_capacity_or_delivery_detected")


def init_camera(root, settings):
    from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
    from scheduler_runner.tasks.reports.kpi_contract import load_profile
    db = root/"camera.sqlite"
    profile = load_profile(REPO/"docs/kpi-agent/contracts/profile-v1.json")
    kwargs = dict(state_root=root, mode="production", agent_code=settings["agent"], home_point=settings["pvz"])
    if db.exists():
        # Never migrate an existing database; only check the already prepared v2.
        KPIStore(db, **kwargs)
        if db_status(root,"camera.sqlite")["schema"] != 2:
            raise ValueError("camera_requires_prepared_v2")
        return
    store = KPIStore(db, profile=profile, **kwargs)
    if not migrate_camera_schema(store, root/"camera-v1-backup.sqlite"):
        raise ValueError("camera_initialization_failed")


def check_camera_manifest(root, settings):
    from scheduler_runner.tasks.cameras.camera_agent import _manifest
    spec, _, roots, _, _ = _manifest(root/"camera.json", "production", settings["pvz"], root)
    if (spec["agentCode"] != settings["agent"] or spec["pickupPointCode"] != POINT or spec["timezone"] != "+03:00"
            or spec["profileVersion"] != 1 or len(spec["cameras"])>16):
        raise ValueError("camera_pilot_scope")
    if any(p == root or p in root.parents or root in p.parents for p in roots.values()):
        raise ValueError("pilot_archive_overlap")


def cloud_ini(root, settings):
    spec = read_json(root/"cloud.json")
    if set(spec) != {"archive"} or not Path(spec["archive"]).is_absolute():
        raise ValueError("verified_cloud_archive_required")
    archive = Path(spec["archive"])
    if ".." in archive.parts or archive==root or archive in root.parents or root in archive.parents:
        raise ValueError("pilot_archive_overlap")
    cfg = configparser.ConfigParser(interpolation=None)
    cfg["DEFAULT"] = {"ENV_MODE":"production","PVZ_ID":settings["pvz"]}
    cfg["CLOUD_ARCHIVE"] = {"agent":settings["agent"],"point":POINT,"device":"pvz115-cloud",
                            "archive":str(archive),"heartbeat_ms":"3600000","profile_version":"1"}
    path=root/"cloud.ini"
    # Only ever create a new dedicated config; no edits to an existing one.
    from io import StringIO
    buf=StringIO();cfg.write(buf)
    if path.exists():
        if path.read_text(encoding="utf-8") != buf.getvalue():
            raise ValueError("cloud_configuration_changed")
    else:
        with path.open("x",encoding="utf-8") as file: file.write(buf.getvalue())
    return path


def command(root, domain, settings):
    mod, name, profile, timeout = DOMAINS[domain]
    if domain == "camera":
        check_camera_manifest(root, settings)
        init_camera(root, settings)
    ini = cloud_ini(root, settings) if domain=="cloud" else root/"pilot.ini"
    args = ["collect", "--ini", str(ini), "--state-root", str(root), "--db", str(root/name), "--profile", str(REPO/profile)]
    if domain == "camera": args.extend(["--manifest",str(root/"camera.json")])
    # -I avoids inherited Python search paths; import only from pinned checkout.
    code = "import sys,runpy; sys.path.insert(0,sys.argv.pop(1)); m=sys.argv.pop(1); runpy.run_module(m,run_name='__main__')"
    return [sys.executable,"-I","-B","-c",code,str(REPO),mod,*args], timeout


def run(root, domain, settings):
    _, name, _, _ = DOMAINS[domain]
    try:
        enforce_capacity(root,name)
        args, timeout = command(root,domain,settings)
    except (ValueError,OSError,RuntimeError,sqlite3.Error):
        report={"domain":domain,"at":utc_now().isoformat(),"exit":2,"result":{"status":"pilot_guard_or_setup_error"}}
        append_report(root,report)
        return 2
    env = dict(os.environ)
    env["SCHEDULER_ENV_FILE"] = str(root/"no-secrets.env")
    env["PVZ_CONFIG_PATH"] = str(root/"pilot.ini")
    try:
        result = subprocess.run(args,cwd=REPO,env=env,capture_output=True,timeout=timeout)
    except (OSError,subprocess.TimeoutExpired):
        append_report(root,{"domain":domain,"at":utc_now().isoformat(),"exit":2,"result":{"status":"collector_timeout_or_start_error"}})
        return 2
    try:
        raw=json.loads(result.stdout.decode("utf-8"))
        safe={k:v for k,v in raw.items() if k in {"status","reason","observations","recorded","unchanged","stale"}
              and (type(v) is int or (type(v) is str and re.fullmatch(r"[a-zA-Z0-9_]{1,80}",v)))}
    except (ValueError,TypeError,AttributeError):
        safe={"status":"invalid_collector_output"}
    report={"domain":domain,"at":utc_now().isoformat(),"exit":result.returncode,"result":safe,"db":db_status(root,name)}
    append_report(root,report)
    return 0 if result.returncode==0 and safe.get("status") not in {None,"invalid_collector_output"} else 2


def append_report(root,report):
    with (root/"pilot-log.jsonl").open("a",encoding="utf-8") as file:
        file.write(json.dumps(report,ensure_ascii=True)+"\n")
    print(json.dumps(report,ensure_ascii=True))


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,required=True)
    sub=p.add_subparsers(dest="action",required=True)
    i=sub.add_parser("init");i.add_argument("--pvz-id",required=True);i.add_argument("--host",required=True);i.add_argument("--agent",required=True);i.add_argument("--commit",required=True)
    r=sub.add_parser("run");r.add_argument("domain",choices=tuple(DOMAINS))
    sub.add_parser("status")
    args=p.parse_args(argv)
    try:
        if sys.platform!="win32": raise ValueError("windows_only")
        root=local_root(args.root)
        pvz=live_identity();host=platform.node()
        if args.action=="init":
            if args.pvz_id!=pvz or args.host.casefold()!=host.casefold(): raise ValueError("wrong_target")
            check_repo(args.commit)
            make_config(root,pvz,host,args.agent,commit=args.commit)
            print('{"status":"initialized_local_only"}')
            return 0
        s=load_settings(root,pvz,host,run=args.action=="run")
        check_repo(s["commit"])
        if args.action=="status":
            print(json.dumps({"commit":s["commit"],"expires":s["expires"],"stopped":(root/"STOP").exists(),"databases":{d:db_status(root,n) for d,(_,n,_,_) in DOMAINS.items()}},ensure_ascii=True))
            return 0
        return run(root,args.domain,s)
    except (ValueError,OSError,KeyError,TypeError,sqlite3.Error,configparser.Error,RuntimeError,subprocess.SubprocessError):
        print('{"status":"pilot_rejected_or_error"}')
        return 2


if __name__=="__main__":
    sys.path.insert(0,str(REPO))
    raise SystemExit(main())
