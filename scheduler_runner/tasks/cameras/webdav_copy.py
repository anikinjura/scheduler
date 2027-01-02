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

from ...agent.registration import local_config_path, local_identity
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


def stable_files(root, days, min_age, *, backlog=None):
    older = older_bytes = 0
    now = time.time_ns()
    candidates = {}

    def fail(exc):
        raise exc

    for folder, dirs, files in os.walk(root, onerror=fail):
        dirs[:] = [d for d in dirs if not (Path(folder)/d).is_symlink()
                   and not getattr((Path(folder)/d).lstat(), "st_file_attributes", 0)
                   & stat.FILE_ATTRIBUTE_REPARSE_POINT]
        for name in files:
            path = Path(folder)/name
            if path.suffix.lower() not in {".jpg", ".jpeg", ".mp4"}:
                continue
            sig = _signature(path)
            if sig and now - sig[1] > days * 86400 * 10**9:
                older += 1
                older_bytes += sig[0]
            elif sig and min_age * 10**9 <= now - sig[1] <= days * 86400 * 10**9:
                candidates[path] = sig
    if backlog is not None:
        backlog.update(older_than_window_files=older, older_than_window_bytes=older_bytes)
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


def _settings(ini):
    settings = configparser.ConfigParser(interpolation=None)
    with ini.open(encoding="utf-8-sig") as file:
        settings.read_file(file)
    # No inherited DEFAULT switches and no broker, grant or profile dependencies.
    agent = settings._sections.get("AGENT", {})
    cfg = settings._sections.get("WEBDAV_COPY", {})
    if any(section.get("enabled", "").lower() != "true" for section in (agent, cfg)):
        return None
    local = local_identity(settings.defaults())
    destination = _destination(cfg["destination"])
    if (cfg["mode"] != "shadow" or not re.fullmatch(r"[A-Za-z0-9_-]+", agent["point"])
            or destination.split(":", 1)[1] != "shadow/" + agent["point"]):
        raise ValueError("invalid shadow prefix")
    return cfg, local.mode


def runner_task(name):
    ini = local_config_path()
    if _settings(ini) is None:
        return None
    return dict(name=name, user="operator", module="scheduler_runner.tasks.cameras.copy_agent",
                args=["webdav", str(ini.absolute())], timeout=1920)


def run(ini=None):
    ini = ini or local_config_path()
    settings = _settings(ini)
    if settings is None:
        return dict(reason="disabled", complete=False)
    cfg, mode = settings
    if os.name != "nt":
        raise ValueError("Windows required")
    source, exe, config = (Path(cfg[k]) for k in ("source", "rclone", "config"))
    if not all(p.is_absolute() and p.resolve(strict=True) == p for p in (source, exe, config)):
        raise ValueError("absolute paths required")
    if not source.is_dir() or not exe.is_file() or not config.is_file():
        raise ValueError("missing copy inputs")
    if config.is_relative_to(source) or config.samefile(ini) or config.samefile(exe):
        raise ValueError("external rclone configuration required")
    remote = configparser.ConfigParser(interpolation=None)
    with config.open(encoding="utf-8-sig") as file:
        remote.read_file(file)
    target = remote._sections[cfg["destination"].split(":", 1)[0]]
    if target.get("type") != "webdav" or not target.get("url"):
        raise ValueError("WebDAV remote required")
    if mode == "production" and (not target["url"].startswith("https://")
                                 or not target.get("user") or not target.get("pass")):
        raise ValueError("protected WebDAV configuration required")
    rate = int(cfg.get("kib_per_second", 512))
    age = int(cfg.get("min_age_seconds", 120))
    days = int(cfg.get("days", 3))
    timeout = int(cfg.get("timeout_seconds", 1800))
    if not (1 <= timeout <= 1800 and rate == 512 and 60 <= age < 86400 and 1 <= days <= 30):
        raise ValueError("invalid copy limits")
    destination = cfg["destination"]
    selected = {}
    backlog = dict(older_than_window_files=None, older_than_window_bytes=None)
    incomplete_reason = None
    transferred = 0
    exit_code = None

    def count(root, days):
        selected.update(stable_files(root, days, age, backlog=backlog))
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
            if b"immutable file modified" in proc.stderr:
                incomplete_reason = "destination_conflict"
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
    complete = attempt.complete and attempt.reason in ("no_files", "copied", "skipped")
    reason = "skipped_by_size" if attempt.reason == "skipped" else attempt.reason
    return dict(reason=incomplete_reason or reason, selected=attempt.encountered, rclone_exit=exit_code,
                copied=attempt.copied if complete else None,
                skipped_by_size=attempt.skipped if complete else None,
                complete=complete, bytes=transferred, archive_verified=False, **backlog)


def save_result(ini, result):
    """Persist only the last sanitized CLI result, never rclone output or paths."""
    from datetime import datetime, timezone
    import tempfile
    from ...agent.paths import local_path
    settings = configparser.ConfigParser(interpolation=None)
    with (ini or local_config_path()).open(encoding="utf-8-sig") as file:
        settings.read_file(file)
    agent = settings._sections["AGENT"]
    if "state_root" not in agent:  # standalone S5 lab
        return
    root = Path(agent["state_root"])
    path = local_path(root, root/"webdav-last.json")
    data = dict(at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                installation=agent["installation_id"], point=agent["point"],
                reason=result["reason"], copied=result.get("copied"),
                skipped_by_size=result.get("skipped_by_size"), bytes=result.get("bytes"),
                older_than_window_files=result.get("older_than_window_files"))
    with tempfile.NamedTemporaryFile(dir=root, delete=False) as f:
        f.write(json.dumps(data).encode())
    try:
        os.replace(f.name, path)
    finally:
        Path(f.name).unlink(missing_ok=True)


def last_result(ini, root):
    from ...agent.paths import local_path
    agent = ini._sections["AGENT"]
    mode = "shadow" if ini._sections["WEBDAV_COPY"].get("enabled", "").lower() == "true" else "disabled"
    path = local_path(root, root/"webdav-last.json")
    if not path.exists():
        return mode + " — нет результата"
    with path.open("rb") as f:
        row = json.loads(f.read(2049))
    if (not isinstance(row, dict) or row.get("installation") != agent["installation_id"]
            or row.get("point") != agent["point"] or type(row.get("reason")) is not str
            or not re.fullmatch("[a-z_]{1,48}", row["reason"]) or type(row.get("at")) is not str
            or not re.fullmatch(r"[0-9T:+-]{25}", row["at"])):
        raise ValueError("invalid result")
    counts = " ".join(f"{k}={row[k] if type(row.get(k)) is int else 'н/д'}"
                      for k in ("copied", "skipped_by_size", "bytes", "older_than_window_files"))
    return f"{mode} — {row['at']} {row['reason']} {counts}"
