"""Explicit CloudMonitor read/list observation; does not launch legacy alerts."""
import argparse
import configparser
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import time

from ..operations import cloud, contract as c, runtime


def parser():
    p=argparse.ArgumentParser(description=__doc__)
    subs=p.add_subparsers(dest="action",required=True)
    for action in ("collect","send"):
        cmd=subs.add_parser(action)
        for flag in ("ini","state-root","db"):
            cmd.add_argument("--"+flag,required=True,type=Path)
        if action=="collect":
            cmd.add_argument("--profile",required=True,type=Path)
            cmd.add_argument("--test-timeout",action="store_true")
        else:
            cmd.add_argument("--url",required=True)
            cmd.add_argument("--token-file",required=True,type=Path)
            cmd.add_argument("--trust-file",required=True,type=Path)
    return p


def execute(args):
    mode,pvz,scope,settings=runtime.config(args.ini,section="CLOUD_ARCHIVE",
                             required=("archive","heartbeat_ms","profile_version"))
    if args.action=="send":
        return runtime.send(args,cloud.CLOUD,mode,pvz,scope)
    if not args.profile.is_absolute():
        raise ValueError("absolute profile required")
    runtime.preflight(args,mode,args.profile)
    profile=c.profile(cloud.CLOUD,c.strict_json(runtime.read_limited(args.profile)))
    if profile["schemaVersion"]!=int(settings["profile_version"]):
        raise ValueError("profile version not enabled")
    heartbeat=int(settings["heartbeat_ms"])
    if not 1<=heartbeat<=86_400_000:
        raise ValueError("invalid heartbeat")
    archive=Path(settings["archive"])
    if not archive.is_absolute() or ".." in archive.parts:
        raise ValueError("absolute archive required")
    if mode=="test":
        runtime.test_root(args.state_root)
        local=Path(args.state_root)/"archives"
        if archive==local or not archive.is_relative_to(local) or archive.resolve()!=archive:
            raise ValueError("synthetic archive required")
    elif args.test_timeout:
        raise ValueError("fixture blocked in production")
    if args.db.exists():
        target = runtime.store(args,cloud.CLOUD,mode,pvz,scope)
        target.verify(profile)
    else:
        target = None
    observed=c.stamp(datetime.now(timezone.utc))
    if args.test_timeout:
        # A controlled hanging probe; does not touch even synthetic archive.
        reading, reason=cloud.collect(archive,timeout_seconds=.02,probe=lambda _: (time.sleep(.2) or "accessible"))
    else:
        reading, reason=cloud.collect(archive)
    if target is None:
        target=runtime.store(args,cloud.CLOUD,mode,pvz,scope,create=True)
    state=target.record(reading,reason,observed,profile,now_ms=time.time_ns()//1_000_000,heartbeat_ms=heartbeat)
    return {"status":state,"reason":reason}


def main(argv=None):
    args=parser().parse_args(argv)
    try:
        result=execute(args)
    except (ValueError,TypeError,KeyError,OSError,configparser.Error, sqlite3.Error,OverflowError,RecursionError):
        print('{"status":"rejected_or_error","reason":"cloud_configuration_probe_or_storage"}')
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
