"""Structured test collector; deliberately independent of legacy alert policy."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import stat


@dataclass(frozen=True)
class CameraCheck:
    camera_id: str | None
    source: str
    observed: datetime
    quality: str
    reason: str
    value: bool | None = None
    evidence: datetime | None = None
    file_count: int | None = None


def is_dir(path):
    try:
        return stat.S_ISDIR(path.stat().st_mode)
    except FileNotFoundError:
        return False


def file_times(folder):
    if not is_dir(folder):
        # A non-directory in place of an existing hourly folder is corruption.
        try:
            folder.stat()
        except FileNotFoundError:
            return []
        raise NotADirectoryError
    times = []
    for entry in folder.iterdir():
        info = entry.stat(follow_symlinks=False)
        if stat.S_ISREG(info.st_mode):
            times.append(info.st_mtime)
    return times


def check_camera(camera_id, source, root, uid, path_builder, layout, min_files, hours, now):
    """Report archive evidence, not camera availability or acquisition timestamp."""
    def result(quality, reason, value=None, evidence=None, count=None):
        return CameraCheck(camera_id, source, now, quality, reason, value, evidence, count)

    if path_builder is None or layout is None:
        return result("unknown", "unsupported")
    if root is None:
        return result("unknown", "source_unavailable")
    try:
        # Merely stat'ing a directory is not sufficient to detect access denial.
        if not is_dir(root):
            return result("unknown", "source_unavailable")
        next(root.iterdir(), None)
        checked = set()
        highest_count = 0
        for offset in range(hours):
            folder = path_builder(root, uid, now - timedelta(hours=offset))
            if folder in checked:
                continue
            checked.add(folder)
            times = file_times(folder)
            highest_count = max(highest_count, len(times))
            if len(times) >= min_files:
                evidence = datetime.fromtimestamp(max(times), timezone.utc)
                if evidence > now.astimezone(timezone.utc):
                    return result("unknown", "clock_invalid", count=len(times))
                return result("good", "fresh", True, evidence, len(times))

        base, depth = layout
        latest = root / base / uid
        for _ in range(depth):
            if not is_dir(latest):
                return result("good", "missing", False, count=highest_count)
            children = [entry for entry in latest.iterdir()
                        if entry.name.isascii() and entry.name.isdecimal() and is_dir(entry)]
            if not children:
                return result("good", "missing", False, count=highest_count)
            latest = max(children, key=lambda entry: entry.name)
        times = file_times(latest)
        if not times:
            return result("good", "missing", False, count=highest_count)
        evidence = datetime.fromtimestamp(max(times), timezone.utc)
        age = now.astimezone(timezone.utc) - evidence
        if age < timedelta(0):
            return result("unknown", "clock_invalid", count=len(times))
        # Do not let a current undersized bucket bypass its file-count threshold.
        if latest not in checked and age <= timedelta(hours=hours):
            return result("degraded", "lag_tolerated", True, evidence, len(times))
        return result("good", "stale", False, evidence, highest_count)
    except OSError:
        return result("unknown", "source_unavailable")
    except (ValueError, OverflowError):
        return result("unknown", "clock_invalid")
