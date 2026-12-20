"""Cloud archive directory listing probe, not a write test or freshness check."""
import os
from pathlib import Path
from queue import Empty, Queue
import stat
from threading import Thread

from .contract import Stream

_READINGS = {"accessible": True, "missing": False, "not_directory": False,
             "permission": None, "io_error": None, "timeout": None}


def validate_reading(reason, reading):
    if (type(reason) is not str or reason not in _READINGS or
            type(reading) is not dict or set(reading) != {"listable"} or reading["listable"] is not _READINGS[reason]):
        raise ValueError("invalid cloud archive reading")


CLOUD = Stream("cloud_archive_status", "/operations/cloud/ingest", ("listable",), validate_reading)


def probe_directory(path: Path):
    # No creates, cleanup or file reads; opening an empty directory counts as accessible.
    try:
        if not stat.S_ISDIR(path.stat().st_mode):
            return "not_directory"
        with os.scandir(path) as directory:
            next(directory, None)
        return "accessible"
    except FileNotFoundError:
        return "missing"
    except NotADirectoryError:
        return "not_directory"
    except PermissionError:
        return "permission"
    except OSError:
        return "io_error"


def collect(path, *, timeout_seconds=15, probe=probe_directory):
    if not 0 < timeout_seconds <= 40:
        raise ValueError("invalid timeout")
    ready = Queue(maxsize=1)

    def work():
        result = probe(path)
        # Detached worker has no credentials, persistence or callbacks. A late
        # result cannot emit or modify the observation returned to the caller.
        ready.put(result)

    Thread(target=work, daemon=True, name="cloud-read-probe").start()
    try:
        reason = ready.get(timeout=timeout_seconds)
    except Empty:
        reason = "timeout"
    return {"listable":_READINGS[reason]}, reason
