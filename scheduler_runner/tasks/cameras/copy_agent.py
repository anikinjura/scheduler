"""Explicit synthetic copy/HTTPS and opt-in local production completion capture."""
import argparse
import configparser
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sqlite3
import stat
import sys
import time
from uuid import uuid4

from .copy_attempt import run_attempt
from ..operations import contract as c, runtime
from ..operations.copy_result import COPY


def parser():
    commands = argparse.ArgumentParser(description=__doc__)
    sub = commands.add_subparsers(dest="action", required=True)
    webdav = sub.add_parser("webdav", help="One bounded camera copy without shutdown or telemetry")
    webdav.add_argument("ini", type=Path, nargs="?")
    webdav.add_argument("--detailed_logs", action="store_true")
    for action in ("collect-test", "copy-production", "send"):
        command = sub.add_parser(action)
        for option in ("ini", "state-root", "db"):
            command.add_argument("--"+option, type=Path, required=True)
        if action == "send":
            command.add_argument("--url", required=True)
            command.add_argument("--token-file", type=Path, required=True)
            command.add_argument("--trust-file", type=Path, required=True)
        else:
            command.add_argument("--profile", type=Path, required=True)
        if action == "collect-test":
            command.add_argument("--days", type=int, default=3, choices=range(1, 31))
            command.add_argument("--conflict-mode", choices=("skip","rename"), default="skip")
        if action == "copy-production":
            command.add_argument("legacy", nargs=argparse.REMAINDER)
    return commands


def settings(args):
    return runtime.config(args.ini, section="COPY_RESULT", required=("profile_version",))


def prepare(args, mode, pvz, scope, configuration):
    if not args.profile.is_absolute() or args.profile.resolve() != args.profile:
        raise ValueError("absolute local copy profile required")
    if mode == "production":
        import ctypes
        # A mapped or UNC network drive is not a local telemetry directory.
        drive_type = ctypes.windll.kernel32.GetDriveTypeW
        drive_type.argtypes, drive_type.restype = (ctypes.c_wchar_p,), ctypes.c_uint
        for path in (args.state_root, args.ini, args.profile):
            if not path.is_absolute() or drive_type(str(path.anchor)) != 3:
                raise ValueError("copy telemetry requires a local fixed drive")
    runtime.preflight(args, mode, args.profile)
    profile = c.profile(COPY, c.strict_json(runtime.read_limited(args.profile)))
    if profile["schemaVersion"] != int(configuration["profile_version"]):
        raise ValueError("copy profile version not enabled")
    queue = runtime.store(args, COPY, mode, pvz, scope) if args.db.exists() else None
    if queue is not None:
        queue.verify(profile)
    return queue, profile


def persist(args, mode, pvz, scope, queue, profile, run_id, attempt, completed_at):
    if queue is None:
        queue = runtime.store(args, COPY, mode, pvz, scope, create=True)
    return queue.record_copy_attempt(attempt.reading(run_id), attempt.reason, completed_at,
                                     profile, now_ms=time.time_ns()//1_000_000)


def _tree(path):
    """Test fixtures may be absent, but no aliases, device files or reparse entries."""
    def one(candidate, *, directory=False):
        info = candidate.lstat()
        if (stat.S_ISLNK(info.st_mode) or
                getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)):
            raise ValueError("unsafe fixture link")
        if stat.S_ISDIR(info.st_mode):
            return True
        if directory or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unsafe fixture entry")
        return False

    try:
        one(path, directory=True)
    except FileNotFoundError:
        return
    stack, count = [path], 0
    while stack:
        with os.scandir(stack.pop()) as entries:
            for entry in entries:
                count += 1
                if count > 4096:
                    raise ValueError("test fixture too large")
                child = Path(entry.path)
                if one(child):
                    stack.append(child)


def collect_test(args, mode, pvz, scope, configuration):
    if mode != "test":
        raise ValueError("synthetic copy requires test mode")
    queue, profile = prepare(args, mode, pvz, scope, configuration)
    source, dest = (args.state_root/name for name in ("source", "destination"))
    for path in (source, dest):
        _tree(path)
    run_id = str(uuid4())
    attempt, _, _ = run_attempt((source,), dest, max_age_days=args.days, conflict_mode=args.conflict_mode,
                                     logger=logging.Logger("synthetic-copy", level=logging.CRITICAL+1))
    state = persist(args, mode, pvz, scope, queue, profile, run_id, attempt, c.stamp(datetime.now(timezone.utc)))
    # JSON status is for ingestion; a non-success result still exits 1 in the synthetic CLI.
    return {"status":state, "reason":attempt.reason, **attempt.reading(run_id)}, int(attempt.reason not in {"copied","skipped","no_files"})


def _production_preflight(args):
    if sys.platform != "win32":
        raise ValueError("production copy requires Windows")
    mode, pvz, scope, configuration = settings(args)
    if mode != "production":
        raise ValueError("copy configuration requires production mode")
    from config.base_config import ENV_MODE, PVZ_ID
    if ENV_MODE != "production" or pvz != PVZ_ID:
        raise ValueError("copy telemetry identity differs from local project")
    queue, profile = prepare(args, mode, pvz, scope, configuration)
    return mode, pvz, scope, queue, profile


def _production_copy(args, prepared):
    from . import CopyScript
    mode, pvz, scope, queue, profile = prepared

    def callback(run_id, attempt):
        completed_at = c.stamp(datetime.now(timezone.utc))
        persist(args, mode, pvz, scope, queue, profile, run_id, attempt, completed_at)

    legacy = args.legacy[1:] if args.legacy[:1] == ["--"] else args.legacy
    # CopyScript owns exit/notification/shutdown. Bad persistence cannot interrupt it.
    CopyScript.main(legacy, result_callback=callback)


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    if args.action == "webdav":
        from .webdav_copy import run, save_result
        try:
            result = run(args.ini)
        except BlockingIOError:
            result = {"reason": "webdav_busy"}
        except (ValueError, KeyError, OSError, configparser.Error):
            result = {"reason": "webdav_preflight_failed"}
        if result["reason"] != "disabled":
            try:
                save_result(args.ini, result)
            except (OSError, ValueError, KeyError, configparser.Error):
                print('{"status":"webdav_result_unavailable"}')
                return 2
        print(json.dumps(result, sort_keys=True))
        if result["reason"] in ("webdav_busy", "webdav_preflight_failed"):
            return 3 if result["reason"] == "webdav_busy" else 2
        return 0 if result["reason"] in ("disabled", "copied", "skipped_by_size", "no_files") else 1
    if args.action == "copy-production":
        # Reject invalid explicit launch settings before calling any legacy copier.
        try:
            prepared = _production_preflight(args)
        except (ValueError,TypeError,KeyError,OSError,configparser.Error,sqlite3.Error,OverflowError,RecursionError):
            print('{"status":"rejected_or_error","reason":"copy_production_preflight"}')
            return 2
        _production_copy(args, prepared)
        return 0
    try:
        mode, pvz, scope, configuration = settings(args)
        if args.action == "send":
            result, rc = runtime.send(args,COPY,mode,pvz,scope), 0
        else:
            result, rc = collect_test(args,mode,pvz,scope,configuration)
    except (ValueError,TypeError,KeyError,OSError,configparser.Error,sqlite3.Error,OverflowError,RecursionError):
        print('{"status":"rejected_or_error","reason":"copy_configuration_fixture_or_storage"}')
        return 2
    print(json.dumps(result,sort_keys=True))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
