"""Explicit Windows health CLI; never invoked by Scheduler registration."""
import argparse
import configparser
from contextlib import redirect_stdout
from datetime import datetime, timezone, timedelta
import io
import json
import os
import re
from pathlib import Path
import sqlite3
import sys
import time
from zoneinfo import ZoneInfo

from . import health_contract as c
from .health_store import HealthStore
from scheduler_runner.agent.paths import local_path
from ...utils.delivery.https_transport import LoopbackTransport
from ...utils.delivery.sender import Sender


def load_config(path):
    ini=configparser.ConfigParser(interpolation=None)
    with path.open(encoding="utf-8") as file:
        ini.read_file(file)
    mode=ini["DEFAULT"]["ENV_MODE"]
    pvz=ini["DEFAULT"]["PVZ_ID"].strip()
    if (mode not in ("test","production") or not pvz or pvz.upper() in ("UNKNOWN","НЕ_НАСТРОЕН")
            or "HEALTH" not in ini):
        raise ValueError("explicit_health_configuration_required")
    h=ini["HEALTH"]
    required={"agent","point","device","timezone"}
    if set(ini._sections["HEALTH"])!=required:
        raise ValueError("unknown_health_configuration")
    identity=tuple(h[k] for k in ("agent","point","device"))
    if not all(c.CODE.fullmatch(v) for v in identity):
        raise ValueError("invalid_health_identity")
    zone=h["timezone"]
    if re.fullmatch(r"[+-](?:0[0-9]|1[0-4]):[0-5][0-9]",zone):
        offset=int(zone[1:3])*60+int(zone[4:])
        if offset>14*60:
            raise ValueError("invalid_health_offset")
        tz=timezone(timedelta(minutes=offset*(1 if zone[0]=="+" else -1)))
    else:
        tz=ZoneInfo(zone)
    return mode,pvz,identity,tz


def read_limited(path, size=1_048_576):
    with path.open("rb") as file:
        buf=file.read(size+1)
    if len(buf)>size:
        raise ValueError("health_input_too_large")
    return buf


def utc_now():
    return datetime.now(timezone.utc)


def observation(probe, *, zone, legacy):
    """Reuse the legacy transforms, not legacy orchestration or IO."""
    if type(probe) is not dict:
        raise ValueError("invalid_probe")
    probe=dict(probe)
    for name in ("disks","volumes","tasks"):
        value=probe.get(name)
        if value is None:
            value=[]
        elif type(value) is dict:
            value=[value]
        if type(value) is not list or len(value)>128 or any(type(i) is not dict for i in value):
            raise ValueError("invalid_probe_section")
        probe[name]=value
    for name in ("system","events"):
        if probe.get(name) is not None and type(probe[name]) is not dict:
            raise ValueError("invalid_probe_section")
    for disk in probe["disks"]:
        attributes=disk.get("smart")
        if attributes is not None and (type(attributes) is not dict
                or any(v is not None and type(v) is not dict for v in attributes.values())):
            raise ValueError("invalid_probe_section")
    now=utc_now()
    disks=legacy.build_disk_rows(probe,"test","")
    row=legacy.build_health_row(probe,{}, {},disks,"test","")
    from .health_collector import normalize_health
    # PowerShell emits Windows local time without offset. An independent
    # explicit named timezone turns collected/boot time into UTC.
    data=normalize_health(row,disks,probe,zone)
    return c.normalize(data,observed=data["observed_at"] or now.isoformat())


def collect_probe(args, mode, zone):
    if mode=="test":
        if args.fixture is None:
            raise ValueError("test_health_fixture_required")
        data=c.strict_json(read_limited(local_path(args.state_root,args.fixture)).decode("utf-8-sig"))
    else:
        if args.fixture is not None or sys.platform!="win32":
            raise ValueError("production_requires_windows_and_no_fixture")
        data=None
    # Only import read-only helpers; importing base_config is forced to the
    # already validated explicit INI. No main/collect/Sheets/notifiers/Git.
    old=os.environ.get("PVZ_CONFIG_PATH")
    try:
        os.environ["PVZ_CONFIG_PATH"]=str(args.ini)
        with redirect_stdout(io.StringIO()):
            from . import HealthMonitorScript as legacy
        if mode=="production":
            config=legacy.SCRIPT_CONFIG
            try:
                data=legacy.run_probe(config["PROBE_SCRIPT"],config["EVENTS_WINDOW_HOURS"],
                                      config["SCHEDULED_TASKS"],config["PROBE_TIMEOUT_SECONDS"])
            except legacy.ProbeError as exc:
                import subprocess
                return c.normalize({},observed=utc_now().isoformat(),
                                   diagnostic="timeout" if isinstance(exc.__cause__,subprocess.TimeoutExpired)
                                   else "probe_error")
        return observation(data,zone=zone,legacy=legacy)
    finally:
        if old is None:
            os.environ.pop("PVZ_CONFIG_PATH",None)
        else:
            os.environ["PVZ_CONFIG_PATH"]=old


def parser():
    p=argparse.ArgumentParser(description=__doc__)
    subs=p.add_subparsers(dest="action",required=True)
    for action in ("collect","send"):
        cmd=subs.add_parser(action)
        for flag in ("ini","state-root","db"):
            cmd.add_argument("--"+flag,required=True,type=Path)
        if action=="collect":
            cmd.add_argument("--profile",required=True,type=Path)
            cmd.add_argument("--fixture",type=Path)
            cmd.add_argument("--heartbeat-ms",type=int,default=86_400_000)
        else:
            cmd.add_argument("--url",required=True)
            cmd.add_argument("--token-file",required=True,type=Path)
            cmd.add_argument("--trust-file",required=True,type=Path)
    return p


def execute(args):
    # No production operation without an explicit, real local INI/state root.
    ini=args.ini
    if not ini.is_absolute() or ini.resolve()!=ini or ini.is_symlink() or not ini.is_file():
        raise ValueError("health_ini_required")
    database=local_path(args.state_root,args.db)
    protected={str(database.with_name(database.name+s)).casefold() for s in ("","-wal","-shm","-journal")}
    inputs=(ini,*(getattr(args,k,None) for k in ("profile","fixture","token_file","trust_file")))
    if any(p is not None and str(p.resolve()).casefold() in protected for p in inputs):
        raise ValueError("overlapping_health_inputs")
    mode,pvz,(agent,point,device),zone=load_config(ini)
    if mode=="test":
        local_path(args.state_root,ini)
    if args.action=="send":
        if mode!="test":
            raise ValueError("health_send_is_lab_only")
        token=read_limited(local_path(args.state_root,args.token_file),512).decode("ascii").strip()
        trust=local_path(args.state_root,args.trust_file)
        transport=LoopbackTransport(args.url,token,str(trust))
        store=HealthStore(args.db,root=args.state_root,mode=mode,agent=agent,point=point,device=device,pvz=pvz)
        return {"status":"cycle",**Sender(store,transport,lambda:time.time_ns()//1_000_000).cycle()}
    if not 1<=args.heartbeat_ms<=86_400_000:
        raise ValueError("invalid_health_heartbeat")
    cfg=c.profile(c.strict_json(read_limited(args.profile,8192)))
    if args.db.exists():
        HealthStore(args.db,root=args.state_root,mode=mode,agent=agent,point=point,device=device,pvz=pvz)
    else:
        local_path(args.state_root,args.db)
    snapshot=collect_probe(args,mode,zone)
    store=HealthStore(args.db,root=args.state_root,mode=mode,agent=agent,point=point,device=device,pvz=pvz,create=True)
    return {"status":store.record(snapshot,cfg,time.time_ns()//1_000_000,args.heartbeat_ms),
            "reason":snapshot[2]}


def main():
    args=parser().parse_args()
    try:
        result=execute(args)
    except (ValueError, KeyError, TypeError, AttributeError, OSError, sqlite3.Error, configparser.Error, OverflowError, RecursionError):
        print(json.dumps({"status":"rejected_or_error","reason":"health_configuration_probe_or_storage"}))
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
