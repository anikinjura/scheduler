"""One bounded read-only local archive scan, independent of legacy alerts."""
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from queue import Empty, Queue
import stat
from threading import Event, Thread

from .camera_collector import CameraCheck
from .camera_paths import unv_path_builder, xiaomi_path_builder

_BUILDERS = {"unv": unv_path_builder, "xiaomi": xiaomi_path_builder}
_HOURS = 2
_MAX_LAG_BUCKETS = 24
_REPARSE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


@dataclass(frozen=True)
class LocalCamera:
    camera_id: str
    uid: str
    root_key: str = "default"


@dataclass(frozen=True)
class SourceDiagnostic:
    source: str
    observed: datetime
    reason: str


@dataclass(frozen=True)
class ScanBatch:
    observed: datetime
    checks: tuple[CameraCheck, ...] = ()
    diagnostic: SourceDiagnostic | None = None
    fs_calls: int | None = None


def _link(info):
    return stat.S_ISLNK(info.st_mode) or bool(getattr(info, "st_file_attributes", 0) & _REPARSE)


def _component(value):
    return (isinstance(value, str) and bool(value) and value not in (".", "..")
            and not any(c in value for c in "/\\:\x00"))


class _Walker:
    def __init__(self, stop):
        self.stop = stop
        self.calls = 0
        self.directories = {}
        self.roots = set()

    def io(self, operation, *args):
        if self.stop.is_set():
            raise TimeoutError
        self.calls += 1
        return operation(*args)

    def exists_directory(self, path):
        if path not in self.directories:
            try:
                info = self.io(path.lstat)
            except FileNotFoundError:
                self.directories[path] = False
            else:
                if _link(info) or not stat.S_ISDIR(info.st_mode):
                    raise NotADirectoryError
                self.directories[path] = True
        return self.directories[path]

    def check_root(self, root):
        if root not in self.roots:
            for ancestor in (*reversed(root.parents), root):
                if not self.exists_directory(ancestor):
                    return False
            self.io(next, root.iterdir(), None)
            self.roots.add(root)
        return True

    def files(self, root, bucket):
        current = root
        for part in bucket.relative_to(root).parts:
            current /= part
            if not self.exists_directory(current):
                return
        for entry in self.io(current.iterdir):
            info = self.io(entry.lstat)
            if not _link(info) and stat.S_ISREG(info.st_mode):
                yield datetime.fromtimestamp(info.st_mtime, timezone.utc)


def _scan_one(camera, root, now, zone, minimum, lag_buckets, walker):
    def result(quality, reason, value=None, evidence=None, count=None):
        return CameraCheck(camera.camera_id, "local_archive", now, quality, reason, value, evidence, count)

    builder = next((fn for prefix, fn in _BUILDERS.items() if camera.camera_id.startswith(prefix)), None)
    if builder is None or not _component(camera.uid):
        return result("unknown", "unsupported")
    if root is None:
        return result("unknown", "source_unavailable")

    checked = set()
    eligible_since = now - timedelta(hours=_HOURS)
    found, future, largest = False, False, 0
    newest = None
    try:
        # Listing the assigned root verifies traversal access even if the camera
        # directory does not yet exist. Reading no other root is permissible.
        if not walker.check_root(root):
            return result("unknown", "source_unavailable")
        for offset in range(_HOURS + lag_buckets):
            local = (now - timedelta(hours=offset)).astimezone(zone)
            bucket = builder(root, camera.uid, local)
            if bucket in checked:
                continue
            checked.add(bucket)
            # Direct, generated calendar paths avoid trusting arbitrary directory
            # names or walking a full archive tree.
            count = 0
            evidence = None
            for modified in walker.files(root, bucket):
                found = True
                if modified > now:
                    future = True
                elif modified >= eligible_since:
                    count += 1
                    if evidence is None or modified > evidence:
                        evidence = modified
                if modified <= now and (newest is None or modified > newest):
                    newest = modified
            largest = max(largest, count)
            if count >= minimum:
                if offset < _HOURS:
                    return result("good", "fresh", True, evidence, count)
                if not future:
                    return result("degraded", "lag_tolerated", True, evidence, count)
        if future:
            return result("unknown", "clock_invalid")
        if found:
            return result("good", "stale", False, newest, largest)
        return result("good", "missing", False, count=0)
    except OSError:
        return result("unknown", "source_unavailable")
    except (ValueError, OverflowError):
        return result("unknown", "clock_invalid")


def scan_local_archive(
    cameras: Sequence[LocalCamera], roots: Mapping[str, Path], *, clock, zone,
    min_files: int = 1, timeout_seconds: float = 30, lag_buckets: int = _MAX_LAG_BUCKETS,
) -> ScanBatch:
    """Get one sensor snapshot. No worker callback, notification, SQLite or network.

    The caller owns persistence and discards all results if a source timeout
    occurs. A blocked kernel call need not stop when the caller returns.
    """
    if type(min_files) is not int or min_files < 1:
        raise ValueError("min_files must be an integer >= 1")
    if type(lag_buckets) is not int or not 0 <= lag_buckets <= _MAX_LAG_BUCKETS:
        raise ValueError("lag_buckets outside supported bound")
    if type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= 40:
        raise ValueError("timeout must be within 0..40 s")
    if zone is None:
        raise ValueError("an explicit site time zone is required")
    cameras = tuple(cameras)
    if any(not isinstance(camera, LocalCamera) or not _component(camera.camera_id) for camera in cameras):
        raise ValueError("invalid camera identity")
    if len({camera.camera_id for camera in cameras}) != len(cameras):
        raise ValueError("duplicate camera identity")
    roots = {key: Path(path) for key, path in roots.items()}
    if any(not path.is_absolute() or ".." in path.parts for path in roots.values()):
        raise ValueError("roots must be absolute")
    observed = clock()
    if not isinstance(observed, datetime) or observed.utcoffset() is None:
        raise ValueError("clock must return an aware datetime")
    observed = observed.astimezone(timezone.utc)
    observed.astimezone(zone)  # validate explicit zone at caller boundary
    stop = Event()
    mailbox = Queue(maxsize=1)

    def work():
        walker = _Walker(stop)
        try:
            checks = tuple(_scan_one(camera, roots.get(camera.root_key), observed, zone,
                                     min_files, lag_buckets, walker) for camera in cameras)
            answer = ScanBatch(observed, checks, fs_calls=walker.calls)
        except Exception as exc:
            answer = exc
        if not stop.is_set():
            mailbox.put_nowait(answer)

    Thread(target=work, daemon=True, name="local-camera-scan").start()
    try:
        answer = mailbox.get(timeout=timeout_seconds)
    except Empty:
        stop.set()
        return ScanBatch(observed, diagnostic=SourceDiagnostic("local_archive", observed, "timeout"))
    if isinstance(answer, Exception):
        raise answer
    return answer
