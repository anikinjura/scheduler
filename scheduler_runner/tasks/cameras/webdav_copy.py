"""One Windows rclone copy pass. No mount, scheduler, deletion or shutdown."""
import configparser
from contextlib import contextmanager
import json
import logging
import os
from pathlib import Path
import re
import stat
import subprocess
import time

from .copy_attempt import run_attempt


def _destination(value):
    # No local path, inline backend, flags, remote root or parent traversal.
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_-]+:[\w-]+(?:/[\w-]+)*", value):
        raise ValueError("invalid remote directory")
    return value


def _signature(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not info.st_size
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        return None
    return info.st_size, info.st_mtime_ns, info.st_ino


def _closed(path):
    import _winapi
    try:
        # GENERIC_READ, FILE_SHARE_READ, OPEN_EXISTING: refuse an active writer.
        handle = _winapi.CreateFile(str(path), 0x80000000, 1, 0, 3, 0, 0)
    except OSError as exc:
        if exc.winerror == 32:
            return False
        raise
    _winapi.CloseHandle(handle)
    return True


def stable_files(root, days, min_age):
    now = time.time_ns()
    candidates = {}

    def fail(exc):
        raise exc

    for folder, dirs, files in os.walk(root, onerror=fail):
        dirs[:] = [d for d in dirs if not (Path(folder)/d).is_symlink()
                   and not (Path(folder)/d).is_junction()]
        for name in files:
            path = Path(folder)/name
            if path.suffix.lower() not in {".jpg", ".jpeg", ".mp4"}:
                continue
            sig = _signature(path)
            if sig and min_age * 10**9 <= now - sig[1] <= days * 86400 * 10**9:
                candidates[path] = sig
    if candidates:
        time.sleep(2)
    return {p.relative_to(root).as_posix(): sig for p, sig in sorted(candidates.items())
            if _signature(p) == sig and _closed(p)}


@contextmanager
def _exclusive(config):
    import _winapi
    # OPEN_ALWAYS, zero sharing. The child retains the handle if Python is stopped.
    try:
        handle = _winapi.CreateFile(str(config) + ".camera.lock", 0x80000000, 0, 0, 4, 0, 0)
    except OSError as exc:
        if exc.winerror == 32:
            raise BlockingIOError("copy active") from exc
        raise
    try:
        os.set_handle_inheritable(handle, True)
        startup = subprocess.STARTUPINFO()
        startup.lpAttributeList = {"handle_list": [handle]}
        yield startup
    finally:
        _winapi.CloseHandle(handle)


def run(ini):
    if os.name != "nt":
        raise ValueError("Windows required")
    settings = configparser.ConfigParser(interpolation=None)
    with ini.open(encoding="utf-8-sig") as file:
        settings.read_file(file)
    cfg = settings["WEBDAV_COPY"]
    source, exe, config = (Path(cfg[k]) for k in ("source", "rclone", "config"))
    if not all(p.is_absolute() and p.resolve(strict=True) == p for p in (source, exe, config)):
        raise ValueError("absolute paths required")
    if not source.is_dir() or not exe.is_file() or not config.is_file():
        raise ValueError("missing copy inputs")
    rate = cfg.getint("kib_per_second", 1024)
    age = cfg.getint("min_age_seconds", 120)
    days = cfg.getint("days", 3)
    timeout = cfg.getint("timeout_seconds", 1800)
    if not (1 <= timeout <= 86400 and 1 <= rate <= 1048576 and 60 <= age < 86400 and 1 <= days <= 30):
        raise ValueError("invalid copy limits")
    destination = cfg["destination"]
    selected = {}
    incomplete_reason = None
    transferred = 0
    exit_code = None

    def count(root, days):
        selected.update(stable_files(root, days, age))
        return len(selected)

    def upload(*, src, dst, **_):
        nonlocal transferred, exit_code, incomplete_reason
        transferred = None
        cmd = [str(exe), "copy", str(src), dst, "--config", str(config),
               "--files-from-raw=-", "--immutable", "--size-only", "--no-update-modtime",
               "--bwlimit", f"{rate}k", "--transfers", "1",
               "--checkers", "1", "--multi-thread-streams", "0", "--retries", "1",
               "--low-level-retries", "1", "--use-json-log", "--stats", "15s",
               "--stats-log-level", "NOTICE", "--ask-password=false"]
        # Never pass cloud credentials as arguments or emit rclone diagnostics.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RCLONE_")}
        try:
            proc = subprocess.run(cmd, input=("\n".join(selected)+"\n").encode(),
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env,
                                  startupinfo=startup, creationflags=subprocess.CREATE_NO_WINDOW,
                                  timeout=timeout)
        except subprocess.TimeoutExpired:
            incomplete_reason = "rclone_timeout"
            raise
        exit_code = proc.returncode
        for name, before in selected.items():
            try:
                after = _signature(src / name)
            except OSError:
                incomplete_reason = "source_recheck_failed"
                raise
            if after != before:
                incomplete_reason = "source_changed"
                raise OSError("source changed during copy")
        if proc.returncode:
            raise OSError("rclone failed")
        stats = next(row["stats"] for row in map(json.loads, reversed(proc.stderr.splitlines()))
                     if "stats" in row)
        copied, skipped = stats["transfers"], stats["checks"]
        if stats["errors"] or copied + skipped != len(selected):
            raise OSError("incomplete rclone report")
        transferred = stats["bytes"]
        return {"CopiedFiles": copied, "SkippedFiles": skipped}

    with _exclusive(config) as startup:
        attempt, _, _ = run_attempt([source], destination, max_age_days=days,
                                    conflict_mode="skip", count=count, copier=upload,
                                    validate_destination=_destination,
                                    logger=logging.Logger("webdav", logging.CRITICAL+1))
    reason = "skipped_by_size" if attempt.reason == "skipped" else attempt.reason
    return dict(reason=incomplete_reason or reason, selected=attempt.encountered, rclone_exit=exit_code,
                copied=attempt.copied if attempt.complete else None,
                skipped_by_size=attempt.skipped if attempt.complete else None,
                complete=attempt.complete, bytes=transferred)
