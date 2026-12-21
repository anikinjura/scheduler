"""Explicit technical opening observation (not a shift start)."""
import argparse
import configparser
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

from ..operations import contract as c, opening, runtime
from scheduler_runner.agent.paths import local_path

# Provider and ID both required. Distinguish an empty successful scan from
# permission/other failures; send no error strings into telemetry.
PS = r"""$ErrorActionPreference='Stop'
[Console]::OutputEncoding=[Text.Encoding]::UTF8
try {
 $rows=@(Get-WinEvent -FilterHashtable @{LogName='System'; ProviderName='Microsoft-Windows-Power-Troubleshooter'; ID=1; StartTime=(Get-Date).AddHours(-36)} -MaxEvents 512 -ErrorAction Stop)
 $result=@($rows | ForEach-Object { @{provider=$_.ProviderName; id=$_.Id; at=$_.TimeCreated.ToUniversalTime().ToString('o')} })
 ConvertTo-Json -InputObject $result -Compress
} catch {
 if ($_.FullyQualifiedErrorId -like 'NoMatchingEventsFound*') { Write-Output '[]'; exit 0 }
 exit 1
}"""


def windows_wake(now,tz):
    if sys.platform!="win32":
        return opening.evidence("unknown",provider=None)
    try:
        # Use the system binary rather than PATH-searching the user directory.
        import os
        exe=Path(os.environ["SystemRoot"])/"System32"/"WindowsPowerShell"/"v1.0"/"powershell.exe"
        if not exe.is_absolute():
            return opening.evidence("unknown",provider=None)
        result=subprocess.run([str(exe),"-NoProfile","-NonInteractive","-Command",PS],
                              capture_output=True,timeout=10,check=True)
        if len(result.stdout)>131072:
            return opening.evidence("unknown",provider=None)
        return opening.wake(c.strict_json(result.stdout.decode("utf-8-sig")),now,tz)
    except subprocess.TimeoutExpired:
        return opening.evidence("timeout",provider=None)
    except (OSError,ValueError,TypeError,KeyError,subprocess.CalledProcessError):
        return opening.evidence("unknown",provider=None)


def parser():
    p=argparse.ArgumentParser(description=__doc__)
    subs=p.add_subparsers(dest="action",required=True)
    for action in ("collect","send"):
        cmd=subs.add_parser(action)
        for flag in ("ini","state-root","db"):
            cmd.add_argument("--"+flag,required=True,type=Path)
        if action=="collect":
            cmd.add_argument("--profile",required=True,type=Path)
            cmd.add_argument("--wake-fixture",type=Path)
        else:
            cmd.add_argument("--url",required=True)
            cmd.add_argument("--token-file",required=True,type=Path)
            cmd.add_argument("--trust-file",required=True,type=Path)
    return p


CFG=("health_db","health_host","health_max_age_ms","unv_root","unv_uid","xiaomi_root",
     "xiaomi_uid","timezone","window_start","window_end","profile_version","heartbeat_ms")


def execute(args, *, clock=lambda:datetime.now(timezone.utc), wake_reader=windows_wake):
    mode,pvz,scope,settings=runtime.config(args.ini,section="OPENING",required=CFG)
    if args.action=="send":
        return runtime.send(args,opening.OPENING,mode,pvz,scope)
    if not args.profile.is_absolute() or args.profile.resolve()!=args.profile:
        raise ValueError("absolute profile required")
    if mode=="production" and (args.wake_fixture is not None or sys.platform!="win32"):
        raise ValueError("production opening requires Windows and no fixture")
    health=Path(settings["health_db"])
    if not health.is_absolute() or health.resolve()!=health:
        raise ValueError("invalid health path")
    runtime.preflight(args,mode,args.profile,health,
                      *((args.wake_fixture,) if args.wake_fixture is not None else ()))
    if mode=="test":
        local_path(args.state_root,health)
    if not c.codes(settings["health_host"]):
        raise ValueError("invalid health host")
    profile=c.profile(opening.OPENING,c.strict_json(runtime.read_limited(args.profile)))
    if profile["schemaVersion"]!=int(settings["profile_version"]):
        raise ValueError("profile version not enabled")
    heartbeat,health_age=int(settings["heartbeat_ms"]),int(settings["health_max_age_ms"])
    if not 1<=heartbeat<=86_400_000 or not 1<=health_age<=172_800_000:
        raise ValueError("invalid opening freshness setting")
    tz=opening.zone(settings["timezone"])
    start,end=map(opening.clock_time,(settings["window_start"],settings["window_end"]))
    if not start<end:
        raise ValueError("invalid opening window")
    archives=[]
    for family in ("unv","xiaomi"):
        root=Path(settings[f"{family}_root"])
        uid=settings[f"{family}_uid"]
        if (not root.is_absolute() or ".." in root.parts or not c.codes(uid)
                or root.anchor.startswith(("\\\\","//"))):
            raise ValueError("absolute local archive and safe UID required")
        if mode=="test":
            sandbox=Path(args.state_root)/"archives"
            if root==sandbox or not root.is_relative_to(sandbox) or root.resolve()!=root:
                raise ValueError("synthetic archive required")
        archives.append((family,root,uid))
    if archives[0][1]==archives[1][1]:
        raise ValueError("distinct archive roots required")
    target=runtime.store(args,opening.OPENING,mode,pvz,scope) if args.db.exists() else None
    if target:
        target.verify(profile)
    now=clock()
    stamp=c.stamp(now)
    boot=opening.bounded(lambda:opening.boot(health,mode,pvz,scope,settings["health_host"],now,health_age),
                         2,sampledAt=None)
    if mode=="test":
        wake=(opening.wake(c.strict_json(runtime.read_limited(local_path(args.state_root,args.wake_fixture),131072)),now,tz)
              if args.wake_fixture is not None else opening.evidence("unknown",provider=None))
    else:
        wake=wake_reader(now,tz)
    first=opening.bounded(lambda:opening.first_file(archives,now,tz,start,end),5,family=None)
    reading={"localDate":now.astimezone(tz).date().isoformat(),"boot":boot,"wake":wake,"firstFile":first}
    reason="observed" if all(item["status"]=="observed" for item in (boot,wake,first)) else "partial"
    if target is None:
        target=runtime.store(args,opening.OPENING,mode,pvz,scope,create=True)
    result=target.record(reading,reason,stamp,profile,now_ms=time.time_ns()//1_000_000,heartbeat_ms=heartbeat)
    return {"status":result,"reason":reason}


def main(argv=None):
    args=parser().parse_args(argv)
    try:
        result=execute(args)
    except (ValueError,TypeError,KeyError,OSError,configparser.Error,sqlite3.Error,OverflowError,RecursionError):
        print('{"status":"rejected_or_error","reason":"opening_configuration_probe_or_storage"}')
        return 2
    print(json.dumps(result,sort_keys=True))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
