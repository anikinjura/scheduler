#!/usr/bin/env python3
"""Offline replay of scheduler on synthetic inputs. Never invoke deployed tasks."""
import argparse
import datetime as dt
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback
import uuid

HERE = Path(__file__).resolve().parent
REPO_COMMIT = "f0fa3c08bbd969fddc37cae20be0b8d4a612c6d9"
ENV_KEYS = {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "LANG", "LC_ALL"}
PLAN = [
    ("camera", "2026-03-07T09:10:00+03:00", {"schedule": "hourly", "time_window": "09:00-21:00"}),
    ("health", "2026-03-07T10:10:00+03:00", {"schedule": "daily", "time": "10:00"}),
    ("reports", "2026-03-07T21:40:00+03:00", {"schedule": "daily", "time": "21:40"}),
    ("scheduler", "2026-03-07T21:50:00+03:00", {"schedule": "hourly"}),
]

class GuardBlocked(PermissionError):
    pass

def install_guard(root, journal):
    """Defense in depth for trusted local Python adapters, not an OS sandbox."""
    root = root.resolve()
    def block(event):
        journal("guard", "blocked", operation=event)
        raise GuardBlocked("Offline lab rejected " + event)
    def inside(path, dir_fd=None):
        if isinstance(path, int):
            return False
        p = Path(os.fsdecode(path))
        if not p.is_absolute() and dir_fd not in (-1, None):
            try:
                # rmtree on Linux uses fd-relative operations; resolve their actual base.
                basedir = Path(os.readlink(f"/proc/self/fd/{dir_fd}"))
                if not basedir.is_absolute():
                    return False
                p = basedir / p
            except OSError:
                return False
        return p.resolve().is_relative_to(root)
    def hook(event, args):
        if event.startswith("socket.") and event not in {"socket.__new__"}:
            block(event)
        if event == "ctypes.dlopen" or event.startswith("ctypes.dlsym"):
            # Don't block library initialization. No external binaries are run.
            return
        if event.startswith(("subprocess.", "os.exec", "os.spawn", "os.posix_spawn")) or event in {
            "os.system", "os.startfile", "os.fork", "os.forkpty", "os.kill", "os.killpg", "os.chdir"
        }:
            if event == "os.chdir" and args and inside(args[0]):
                return
            block(event)
        if event == "open":
            arg, mode, flags = args
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                if not inside(arg):
                    block(event)
        if event in {"os.symlink", "os.link"}:
            block(event)
        if event in {"os.remove","os.rmdir","os.mkdir","os.chmod","os.chown","os.utime","os.truncate","os.setxattr","os.removexattr"}:
            fd = args[-1] if event in {"os.remove","os.rmdir","os.mkdir","os.chmod","os.chown","os.utime"} else None
            if (not args or not inside(args[0],fd)):
                block(event)
        if event == "shutil.rmtree" and not inside(args[0],args[1]):
            block(event)
        if event == "os.rename":
            if not inside(args[0],args[2]) or not inside(args[1],args[3]):
                block(event)
    sys.addaudithook(hook)

def guard_selftest(root, emit):
    import socket
    def write_outside():
        # A parent directory is guaranteed outside the scenario root.
        return (root.parent / (".negative-probe-" + uuid.uuid4().hex)).open("x")
    def network():
        with socket.socket() as sock:
            return sock.connect(("127.0.0.1", 1))
    probes = (("file_outside", write_outside), ("tcp", network),
              ("process", lambda: subprocess.run([sys.executable, "-c", "raise SystemExit(90)"])))
    for kind, probe in probes:
        try:
            probe()
        except GuardBlocked:
            emit("guard", "selftest_pass", probe=kind)
        else:
            raise RuntimeError("Guard unexpectedly allowed " + kind)

def scheduler_checks(root, emit):
    import logging
    from unittest.mock import patch
    from scheduler_runner.utils.timing import should_run_now
    from scheduler_runner.tasks.system import UpdaterScript as updater
    from scheduler_runner.tasks.system.config.scripts.updater_config import SCHEDULE, SCRIPT_CONFIG
    def moment(hr, mn):
        return dt.datetime(2026, 3, 7, hr, mn)
    task = {"schedule": "hourly", "time_window": "09:00-21:00"}
    for hr, mn, expected in ((8,59,False),(9,0,True),(20,59,True),(21,0,False)):
        observed = should_run_now(task, moment(hr,mn))
        assert observed == expected
        emit("scheduler","schedule_check", at=f"{hr:02d}:{mn:02d}", eligible=observed)
    assert SCRIPT_CONFIG["BRANCH"] == "test"
    assert [x.get("time") for x in SCHEDULE] == ["09:10", "18:10"]
    assert should_run_now(SCHEDULE[0], moment(9,59)) and not should_run_now(SCHEDULE[0], moment(10,0))
    assert not should_run_now({"schedule":"once"}, moment(9,10))
    mock_calls = []
    def simulated_git(args, **kwargs):
        mock_calls.append(" ".join(args[:2]))
        return subprocess.CompletedProcess(args, 0, stdout={"rev-parse": "old\n", "ls-remote": "new\trefs/heads/test\n"}[args[1]], stderr="")
    # Copy-free unit boundary: run actual ref parsing, never execute a git update.
    with patch.object(updater.subprocess,"run", side_effect=simulated_git):
        assert updater.get_local_commit(root, "test") == "old"
        assert updater.get_remote_commit(root, "test") == "new"
    emit("scheduler","update_probe", branch="test", time_slots=["09:10","18:10"],
         fake_git_calls=mock_calls, git_pull_executed=False,
         detail="Daily eligibility uses the hour, Windows launch minute is external")

    from scheduler_runner import runner
    calls=[]
    def record_subprocess(**kwargs):
        calls.append({"name":kwargs["script_name"], "window":kwargs["window"],
                      "timeout":kwargs["timeout"]})
        return True
    dummy={"name":"Test_dispatch","module":"synthetic.task","user":"camera",
           "schedule":"hourly","time_window":"09:00-21:00","timeout":8}
    assert [t["name"] for t in runner.filter_tasks([dummy],"camera")] == ["Test_dispatch"]
    with patch.object(runner,"run_subprocess", side_effect=record_subprocess):
        assert runner.execute_task(dummy, logging.getLogger("lab.runner"), current_time=moment(8,59)) is None
        assert runner.execute_task(dummy, logging.getLogger("lab.runner"), current_time=moment(9,15)) is True
    assert len(calls)==1 and calls[0]["timeout"]==8 and calls[0]["window"].endswith("_09")
    emit("scheduler","real_runner_dispatch", attempted=calls, outside_window_dispatched=False)

def prepare_config(root, pvz):
    ini = root / "pvz_config.ini"
    ini.write_text(f"[DEFAULT]\nPVZ_ID={pvz}\nENV_MODE=test\n", encoding="utf-8")
    config_env = root / "lab.env"
    config_env.write_text("# Intentionally empty. Never copy real secrets.\n", encoding="utf-8")
    env = {k:v for k,v in os.environ.items() if k in ENV_KEYS}
    os.environ.clear()
    os.environ.update(env)
    for k in ("TMPDIR","TEMP","TMP","HOME","APPDATA","LOCALAPPDATA","USERPROFILE","XDG_CONFIG_HOME"):
        os.environ[k] = str(root)
    os.environ.update({"PVZ_CONFIG_PATH": str(ini), "SCHEDULER_ENV_FILE": str(config_env),
                       "SCHEDULER_LOGS_DIR": str(root/"logs"), "PYTHONDONTWRITEBYTECODE":"1"})
    sys.dont_write_bytecode = True
    import tempfile
    tempfile.tempdir = str(root)

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, required=True, help="Local clean clone pinned to the tested commit")
    p.add_argument("--output", type=Path, required=True, help="New directory for all synthetic files and journals")
    p.add_argument("--domain", action="append", choices=tuple(x[0] for x in PLAN))
    p.add_argument("--paced-seconds", type=float, default=0, help="Real interval between virtual schedule slots; maximum 30s")
    p.add_argument("--cycles", type=int, default=1, help="Bounded repeat; each cycle has its own files and no external effects")
    args = p.parse_args()
    if not (0 <= args.paced_seconds <= 30 and 1 <= args.cycles <= 10):
        p.error("Use an interval of 0..30 s and 1..10 cycles")
    repo = args.repo.resolve()
    out = args.output.resolve()
    if out.is_relative_to(repo) or repo.is_relative_to(out) or out == HERE:
        p.error("Synthetic output directory must be separate from the source checkout")
    if not (repo/"scheduler_runner"/"runner.py").is_file() or not (repo/".git").exists():
        p.error("Expected a complete local git clone of scheduler")
    sha = subprocess.check_output(["git","-C", str(repo),"rev-parse","HEAD"],text=True).strip()
    if sha != REPO_COMMIT:
        p.error(f"Expected laboratory baseline {REPO_COMMIT[:7]}, found {sha[:12]}")
    if subprocess.check_output(["git","-C",str(repo),"status","--porcelain"],text=True).strip():
        p.error("Use a clean checkout, not a checkout with local edits")
    out.mkdir(parents=True, mode=0o700, exist_ok=False)
    os.chdir(out)
    with (out/"journal.jsonl").open("x", encoding="utf-8") as journal:
        reports = []
        coordinates = {"cycle": 0, "scenario_time": None}
        def emit(domain,kind,**payload):
            row={"domain":domain,"kind":kind, **coordinates, "data":payload}
            journal.write(json.dumps(row,ensure_ascii=False,default=str)+"\n")
            journal.flush()
        prepare_config(out, "LAB-001")
        sys.path.insert(0,str(repo))
        install_guard(out, emit)
        from config import base_config
        # Redirect all project-relative file effects, while leaving imported source paths intact.
        base_config.LOGS_DIR=out/"logs"
        base_config.REPORTS_DIR=out/"reports"
        base_config.PATH_CONFIG.update(LOGS_ROOT=base_config.LOGS_DIR, REPORTS_ROOT=base_config.REPORTS_DIR)
        from scheduler_runner.utils.timing import should_run_now
        assert base_config.ENV_MODE == "test" and base_config.PVZ_ID == "LAB-001"
        guard_selftest(out,emit)
        emit("lab","started",commit=sha,environment=base_config.ENV_MODE)
        plan = [x for x in PLAN if args.domain is None or x[0] in args.domain]
        try:
            for cycle in range(1,args.cycles+1):
                for i,(domain,stamp,policy) in enumerate(plan):
                    if (cycle>1 or i>0) and args.paced_seconds:
                        time.sleep(args.paced_seconds)
                    coordinates.update(cycle=cycle, scenario_time=stamp)
                    stamp_dt = dt.datetime.fromisoformat(stamp)
                    assert should_run_now(policy,stamp_dt)
                    root = out / f"cycle-{cycle:02d}" / domain
                    root.mkdir(parents=True, exist_ok=False)
                    emit(domain,"scheduled_start",policy=policy)
                    try:
                        run = scheduler_checks if domain=="scheduler" else importlib.import_module(domain+"_lab").run
                        result=run(root,emit)
                        emit(domain,"scheduled_end",status="pass")
                        reports.append({"domain":domain,"cycle":cycle,"status":"pass"})
                    except (Exception,SystemExit) as exc:
                        emit(domain,"scheduled_end",status="fail",error_type=type(exc).__name__,reason=str(exc))
                        reports.append({"domain":domain,"cycle":cycle,"status":"fail"})
                        traceback.print_exc()
            success=bool(reports) and all(t["status"]=="pass" for t in reports)
            (out/"summary.json").write_text(json.dumps({"commit":sha,"environment":"test","scheduled_runs":reports,"ok":success},ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
            emit("lab","finished",success=success,scheduled_runs=len(reports))
        finally:
            journal.flush()
    return 0 if success else 1

if __name__=="__main__":
    raise SystemExit(main())
