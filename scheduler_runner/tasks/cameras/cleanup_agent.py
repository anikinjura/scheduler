"""Explicit synthetic cleanup, opt-in telemetry for scheduled-policy cleanup, and test replay."""
import argparse
import configparser
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from uuid import uuid4

from .cleanup_observation import validate_reported
from .copy_agent import _tree
from ..operations import contract as c, runtime
from ..operations.cleanup_result import CLEANUP, CleanupAttempt
from ...utils.filesystem import call_with_timeout, remove_old_files, remove_empty_folders, remove_old_dated_folders


def parser():
    commands=argparse.ArgumentParser(description=__doc__)
    subs=commands.add_subparsers(dest="action",required=True)
    for action in ("collect-test","cleanup-production","send"):
        cmd=subs.add_parser(action)
        for flag in ("ini","state-root","db"):
            cmd.add_argument("--"+flag,required=True,type=Path)
        if action=="send":
            cmd.add_argument("--url",required=True)
            cmd.add_argument("--token-file",required=True,type=Path)
            cmd.add_argument("--trust-file",required=True,type=Path)
        else:
            cmd.add_argument("--profile",required=True,type=Path)
            cmd.add_argument("--scenario",required=True,choices=("local","network"))
            if action=="collect-test":
                cmd.add_argument("--fixture",required=True,choices=("old","empty","missing","partial","budget"))
    return commands


def settings(args):
    return runtime.config(args.ini,section="CLEANUP_RESULT",required=("profile_version",))


def prepare(args,mode,pvz,scope,settings):
    if not args.profile.is_absolute() or args.profile.resolve()!=args.profile:
        raise ValueError("absolute local cleanup profile required")
    runtime.preflight(args,mode,args.profile)
    profile=c.profile(CLEANUP,c.strict_json(runtime.read_limited(args.profile)))
    if profile["schemaVersion"]!=int(settings["profile_version"]):
        raise ValueError("cleanup profile version not enabled")
    queue=runtime.store(args,CLEANUP,mode,pvz,scope) if args.db.exists() else None
    if queue is not None:
        queue.verify(profile)
    return queue,profile


def persist(args,mode,pvz,scope,queue,profile,run_id,attempt):
    if queue is None:
        queue=runtime.store(args,CLEANUP,mode,pvz,scope,create=True)
    return queue.record_run(attempt.reading(run_id),attempt.reason,c.stamp(datetime.now(timezone.utc)),
                            profile,now_ms=time.time_ns()//1_000_000)


def fixture(root,scenario,case):
    archive=root/"archive"
    if case=="missing":
        return archive
    archive.mkdir()
    if case=="empty":
        return archive
    if scenario=="network":
        folder=archive/"cam"/"20000101"
        folder.mkdir(parents=True)
        (folder/"fixture").touch()
        (archive/"cam"/datetime.now().strftime("%Y%m%d")).mkdir()
    else:
        folder=archive/"folder"
        folder.mkdir()
        old=folder/"old"
        old.touch()
        os.utime(old,(946684800,946684800))
        (archive/"keep").touch()
        if case=="partial":
            sibling=folder/"old-failure"
            sibling.touch()
            os.utime(sibling,(946684800,946684800))
    return archive


def synthetic_attempt(archive,scenario,case):
    attempt=CleanupAttempt(scenario,scenario=="network")
    _tree(archive)  # includes regular, hardlink, symlink, reparse and entry-count guards
    _,blocked=validate_reported(archive)
    if blocked:
        attempt.complete,attempt.blocked=False,blocked
        return attempt
    logger=logging.Logger("synthetic-cleanup",level=logging.CRITICAL+1)
    if scenario=="network":
        remove_old_dated_folders(archive,3,logger,0 if case=="budget" else None,telemetry=attempt)
    else:
        remove_old_files(archive,3,logger,telemetry=attempt)
        remove_empty_folders(archive,logger,telemetry=attempt)
    return attempt


def collect_test(args,mode,pvz,scope,configuration):
    if mode!="test" or (args.fixture=="budget" and args.scenario!="network") or (
            args.fixture=="partial" and args.scenario!="local"):
        raise ValueError("synthetic fixture not allowed")
    queue,profile=prepare(args,mode,pvz,scope,configuration)
    if args.fixture=="partial":
        # Produce a genuine error in the production algorithm without changing
        # OS credentials or assuming umask/root behavior. Inject at unlink only.
        from unittest.mock import patch
        original=Path.unlink

        def guarded_unlink(path,*a,**kw):
            if path.name=="old-failure":
                raise PermissionError
            return original(path,*a,**kw)
    run_id=str(uuid4())
    with tempfile.TemporaryDirectory(prefix="cleanup-fixture-",dir=args.state_root) as tmp:
        private=Path(tmp)
        if private.resolve()!=private or private.parent!=args.state_root:
            raise ValueError("overlapping or aliased fixture")
        archive=fixture(private,args.scenario,args.fixture)
        if args.fixture=="partial":
            with patch.object(Path,"unlink",guarded_unlink):
                attempt=synthetic_attempt(archive,args.scenario,args.fixture)
        else:
            attempt=synthetic_attempt(archive,args.scenario,args.fixture)
    state=persist(args,mode,pvz,scope,queue,profile,run_id,attempt)
    rc=0 if attempt.reason in ("no_candidates","cleaned") else 1
    return {"status":state,"reason":attempt.reason,**attempt.reading(run_id)},rc


def _production_preflight(args):
    if sys.platform!="win32":
        raise ValueError("production cleanup requires Windows")
    mode,pvz,scope,config=settings(args)
    if mode!="production":
        raise ValueError("production cleanup requires production mode")
    project_ini=Path(os.environ.get("PVZ_CONFIG_PATH", r"C:\tools\pvz_config.ini"))
    if project_ini.resolve()!=args.ini.resolve():
        raise ValueError("open the canonical project INI explicitly")
    import ctypes
    drive=ctypes.windll.kernel32.GetDriveTypeW
    drive.argtypes,drive.restype=(ctypes.c_wchar_p,),ctypes.c_uint
    if any(not p.is_absolute() or drive(str(p.anchor))!=3 for p in (args.ini,args.state_root,args.profile)):
        raise ValueError("production telemetry requires a local fixed drive")
    from config.base_config import ENV_MODE, PVZ_ID
    if ENV_MODE!="production" or PVZ_ID!=pvz:
        raise ValueError("different project identity")
    queue,profile=prepare(args,mode,pvz,scope,config)
    from . import CleanupScript
    cfg=CleanupScript.get_scenario_config(args.scenario)
    dirs=(cfg.get("CLEANUP_DIRS") or [cfg["CLEANUP_DIR"]]) if args.scenario=="local" else [cfg["CLEANUP_DIR"]]
    state=args.state_root.resolve()
    # Resolve aliases in a read-only timed worker; never let telemetry path
    # preflight hang indefinitely on an OS-mounted archive. Fail closed if its
    # physical boundary cannot be proved (legacy scheduling is unaffected).
    paths=tuple(Path(path) for path in dirs)
    if any(not path.is_absolute() or ".." in path.parts for path in paths):
        raise ValueError("archive boundary requires absolute paths")
    finished, archives=call_with_timeout(lambda: tuple(path.resolve() for path in paths), 3)
    if not finished:
        raise ValueError("archive overlap validation timed out")
    for archive in archives:
        if state.is_relative_to(archive) or archive.is_relative_to(state):
            raise ValueError("telemetry and cleanup archive overlap")
    return mode,pvz,scope,queue,profile


def _production_cleanup(args,prepared):
    from . import CleanupScript
    mode,pvz,scope,queue,profile=prepared

    def callback(run_id,attempt):
        persist(args,mode,pvz,scope,queue,profile,run_id,attempt)
    # No path, age or policy override. Legacy main owns logging and exit.
    CleanupScript.main(["--input_dir_scenario",args.scenario],result_callback=callback)


def main(argv=None):
    args=parser().parse_args(argv)
    errors=(ValueError,TypeError,KeyError,OSError,configparser.Error,sqlite3.Error,OverflowError,RecursionError)
    if args.action=="cleanup-production":
        try:
            prepared=_production_preflight(args)
        except errors:
            print('{"status":"rejected_or_error","reason":"cleanup_production_preflight"}')
            return 2
        _production_cleanup(args,prepared)
        return 0
    try:
        mode,pvz,scope,config=settings(args)
        if args.action=="send":
            result,rc=runtime.send(args,CLEANUP,mode,pvz,scope),0
        else:
            result,rc=collect_test(args,mode,pvz,scope,config)
    except errors:
        print('{"status":"rejected_or_error","reason":"cleanup_configuration_fixture_or_storage"}')
        return 2
    print(json.dumps(result,sort_keys=True))
    return rc


if __name__=="__main__":
    raise SystemExit(main())
