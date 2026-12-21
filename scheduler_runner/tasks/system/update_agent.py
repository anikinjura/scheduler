"""Explicit updater observation or synthetic attempt; transport is lab-only."""
import argparse
import configparser
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from uuid import uuid4

from ..operations import contract as c, runtime, update_result as update
from scheduler_runner.agent.paths import local_path


def parser():
    commands=argparse.ArgumentParser(description=__doc__)
    subs=commands.add_subparsers(dest="action",required=True)
    for action in ("collect-test","update-production","send"):
        cmd=subs.add_parser(action)
        for flag in ("ini","state-root","db"):
            cmd.add_argument("--"+flag,required=True,type=Path)
        if action=="send":
            cmd.add_argument("--url",required=True)
            cmd.add_argument("--token-file",required=True,type=Path)
            cmd.add_argument("--trust-file",required=True,type=Path)
        else:
            cmd.add_argument("--profile",required=True,type=Path)
            if action=="collect-test":
                cmd.add_argument("--fixture",required=True,type=Path)
            else:
                cmd.add_argument("--dry-run",action="store_true")
    return commands


def settings(args):
    return runtime.config(args.ini,section="UPDATE_RESULT",required=("profile_version",))


def prepare(args,mode,pvz,scope,config):
    if not args.profile.is_absolute() or args.profile.resolve()!=args.profile or not args.profile.is_file():
        raise ValueError("absolute local updater profile required")
    inputs=(args.profile,args.fixture) if args.action=="collect-test" else (args.profile,)
    runtime.preflight(args,mode,*inputs)
    profile=c.profile(update.UPDATE,c.strict_json(runtime.read_limited(args.profile)))
    if profile["schemaVersion"]!=int(config["profile_version"]):
        raise ValueError("update profile not enabled")
    queue=runtime.store(args,update.UPDATE,mode,pvz,scope) if args.db.exists() else None
    if queue is not None:
        queue.verify(profile)
    return queue,profile


def persist(args,mode,pvz,scope,queue,profile,observed,reading,reason):
    if queue is None:
        queue=runtime.store(args,update.UPDATE,mode,pvz,scope,create=True)
    return queue.record_run(reading,reason,observed,profile,now_ms=time.time_ns()//1_000_000)


def fixture(args,mode,pvz,scope,config):
    if mode!="test":
        raise ValueError("update fixtures require test mode")
    queue,profile=prepare(args,mode,pvz,scope,config)
    raw=c.strict_json(runtime.read_limited(local_path(args.state_root,args.fixture)))
    if type(raw) is not dict or set(raw)!={"observedAt","runId","dryRun","headBefore","headAfter","remoteCommit","phase"}:
        raise ValueError("invalid test fixture")
    # Checked synthetic IDs and schema; never interpret strings as Git commands.
    reading,reason=update.result(raw["runId"],raw["dryRun"],raw["headBefore"],raw["headAfter"],
                                 raw["remoteCommit"],raw["phase"])
    state=persist(args,mode,pvz,scope,queue,profile,raw["observedAt"],reading,reason)
    return {"status":state,"reason":reason}


def exact_head(repo):
    """Observe the checked-out commit only. Never change trust or Git config."""
    try:
        p=subprocess.run(["git","rev-parse","--verify","HEAD^{commit}"],cwd=repo,
                         capture_output=True,text=True,timeout=5,check=True)
        return update.oid(p.stdout.strip())
    except (OSError,ValueError,subprocess.SubprocessError,UnicodeError):
        return None


def production_preflight(args):
    if sys.platform!="win32":
        raise ValueError("production updater requires Windows")
    mode,pvz,scope,config=settings(args)
    if mode!="production":
        raise ValueError("production updater requires production mode")
    project_ini=Path(os.environ.get("PVZ_CONFIG_PATH",r"C:\tools\pvz_config.ini"))
    if project_ini.resolve()!=args.ini.resolve():
        raise ValueError("give the canonical project INI")
    import ctypes
    drive=ctypes.windll.kernel32.GetDriveTypeW
    drive.argtypes,drive.restype=(ctypes.c_wchar_p,),ctypes.c_uint
    if any(not p.is_absolute() or drive(str(p.anchor))!=3 for p in (args.ini,args.state_root,args.profile)):
        raise ValueError("local fixed-drive telemetry required")
    queue,profile=prepare(args,mode,pvz,scope,config)
    from config.base_config import ENV_MODE, PVZ_ID
    if ENV_MODE!="production" or PVZ_ID!=pvz:
        raise ValueError("different project identity")
    from . import UpdaterScript as legacy
    path=Path(legacy.SCRIPT_CONFIG["REPO_DIR"]).resolve()
    if args.state_root.is_relative_to(path) or path.is_relative_to(args.state_root):
        raise ValueError("update worktree overlaps local state")
    return mode,pvz,scope,queue,profile,legacy,path


def production_update(args,prepared, *, head=exact_head):
    mode,pvz,scope,queue,profile,legacy,repo=prepared
    before=head(repo)
    run_id=str(uuid4())
    emitted=False

    def observe(phase,remote):
        nonlocal emitted
        if emitted:
            return
        emitted=True
        reading,reason=update.result(run_id,args.dry_run,before,head(repo),remote,phase)
        persist(args,mode,pvz,scope,queue,profile,c.stamp(datetime.now(timezone.utc)),reading,reason)

    try:
        # Same argv[0] comparison used by a direct -m UpdaterScript invocation;
        # the wrapper's different file must not create spurious restarts.
        legacy.main(["--dry-run"] if args.dry_run else [],result_callback=observe,
                    invocation_path=legacy.__file__)
    except (Exception,SystemExit):
        if not emitted:
            try:
                observe("operation_error",None)
            except Exception:
                pass  # Never replace the updater's own error or exit.
        raise


def main(argv=None):
    args=parser().parse_args(argv)
    errors=(ValueError,TypeError,KeyError,OSError,configparser.Error,sqlite3.Error,OverflowError,RecursionError)
    if args.action=="update-production":
        try:
            prepared=production_preflight(args)
        except errors:
            print('{"status":"rejected_or_error","reason":"update_production_preflight"}')
            return 2
        production_update(args,prepared)
        return 0
    try:
        mode,pvz,scope,config=settings(args)
        result=(runtime.send(args,update.UPDATE,mode,pvz,scope) if args.action=="send"
                else fixture(args,mode,pvz,scope,config))
    except errors:
        print('{"status":"rejected_or_error","reason":"update_configuration_fixture_or_storage"}')
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
