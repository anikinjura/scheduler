from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from unittest.mock import patch
from zoneinfo import ZoneInfo
import os

import pytest

from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder, xiaomi_path_builder
from scheduler_runner.tasks.cameras.structured_scan import LocalCamera, scan_local_archive

UTC = timezone.utc
T = datetime(2026, 12, 21, 0, 5, tzinfo=UTC)
UNV = LocalCamera("unv_a", "unv-synthetic", "one")
MI = LocalCamera("xiaomi_b", "mi-synthetic", "two")


def record(bucket, name, modified):
    bucket.mkdir(parents=True, exist_ok=True)
    file = bucket / name
    file.touch()
    os.utime(file, (modified.timestamp(), modified.timestamp()))
    return file


def scan(roots, cameras=(UNV, MI), now=T, zone=UTC, **opts):
    return scan_local_archive(cameras, roots, clock=lambda: now, zone=zone, **opts)


def test_two_roots_midnight_n_minus_one_and_exact_window(tmp_path):
    a, b = tmp_path / "D", tmp_path / "D2"
    a.mkdir(); b.mkdir()
    prev = T - timedelta(hours=1)
    lo = T - timedelta(hours=2)
    x = xiaomi_path_builder(b, MI.uid, T)
    u = unv_path_builder(a, UNV.uid, prev)
    record(x, "low", lo)
    record(x, "high", T)
    record(x, "too_old", lo - timedelta(seconds=1))
    record(u, "first", lo)
    record(unv_path_builder(a, UNV.uid, T), "different_bucket", T)
    record(unv_path_builder(b, UNV.uid, prev), "wrong_root", T)
    (u / "directory").mkdir()
    (u / "symlink").symlink_to(x / "high")
    first = scan({"one": a, "two": b}, min_files=2)
    assert [(v.reason, v.file_count) for v in first.checks] == [("stale", 1), ("fresh", 2)]
    record(u, "second", T)
    second = scan({"one": a, "two": b}, min_files=2)
    assert [v.reason for v in second.checks] == ["fresh", "fresh"]
    assert all(v.evidence == T for v in second.checks)
    # Fast path: no recursive archive listing; this count is educational, not a latency promise.
    assert 0 < second.fs_calls <= 36


def test_lag_n_and_old_unrelated_directories(tmp_path):
    root = tmp_path
    old = unv_path_builder(root, UNV.uid, T - timedelta(hours=4))
    record(old, "one", T)
    (root / "unv_camera" / UNV.uid / "99999999" / "99").mkdir(parents=True)
    unv_path_builder(root, UNV.uid, T).mkdir(parents=True)
    assert scan({"one": root}, (UNV,), min_files=2).checks[0].reason == "stale"
    record(old, "two", T)
    result = scan({"one": root}, (UNV,), min_files=2).checks[0]
    assert (result.quality, result.reason, result.value) == ("degraded", "lag_tolerated", True)


def test_future_mtime_and_independent_previous_bucket(tmp_path):
    current = unv_path_builder(tmp_path, UNV.uid, T)
    record(current, "future", T + timedelta(seconds=1))
    options = dict(roots={"one": tmp_path}, cameras=(UNV,))
    assert scan(**options).checks[0].reason == "clock_invalid"
    record(unv_path_builder(tmp_path, UNV.uid, T-timedelta(hours=1)), "good", T)
    assert scan(**options).checks[0].reason == "fresh"


def test_repeated_fall_back_hour_is_not_rescanned(tmp_path):
    zone = ZoneInfo("America/New_York")
    now = datetime(2026, 11, 1, 6, 5, tzinfo=UTC)
    first, second = [unv_path_builder(tmp_path, UNV.uid, d.astimezone(zone)) for d in (now, now-timedelta(hours=1))]
    assert first == second
    record(first, "one", now)
    walked = []
    original = Path.iterdir

    def note(path):
        walked.append(path)
        return original(path)

    with patch.object(Path, "iterdir", note):
        result = scan({"one": tmp_path}, (UNV,), now=now, zone=zone, min_files=2)
    assert result.checks[0].reason == "stale"
    assert walked.count(first) == 1


def test_missing_wrong_root_and_raced_file(tmp_path):
    a = tmp_path / "D"
    a.mkdir()
    file = record(unv_path_builder(a, UNV.uid, T), "raced", T)
    orig = Path.lstat

    def disappear(path):
        if path == file:
            raise FileNotFoundError
        return orig(path)

    with patch.object(Path, "lstat", disappear):
        result = scan({"one": a, "two": tmp_path/"missing"})
    assert [v.reason for v in result.checks] == ["source_unavailable", "source_unavailable"]
    assert all(v.value is None for v in result.checks)
    file.unlink()
    assert scan({"one": a}, (UNV,)).checks[0].reason == "missing"
    assert scan({"wrong": a}, (UNV,)).checks[0].reason == "source_unavailable"


def test_one_root_denied_and_other_one_fresh(tmp_path):
    a, b = tmp_path/"D", tmp_path/"D2"
    record(unv_path_builder(a, UNV.uid, T), "good", T)
    b.mkdir()
    orig = Path.iterdir

    def denied(path):
        if path == b:
            raise PermissionError
        return orig(path)

    with patch.object(Path, "iterdir", denied):
        result = scan({"one": a, "two": b})
    assert [v.reason for v in result.checks] == ["fresh", "source_unavailable"]
    assert result.diagnostic is None


def test_timeout_discards_previous_success_and_stops_before_more_io(tmp_path):
    a, b = tmp_path/"D", tmp_path/"D2"
    record(unv_path_builder(a, UNV.uid, T), "good", T)
    b.mkdir()
    unblocked, completed = Event(), Event()
    orig = Path.iterdir
    touched = []

    def delayed(path):
        touched.append(path)
        if path == b:
            try:
                assert unblocked.wait(2)
            finally:
                completed.set()
        return orig(path)

    with patch.object(Path, "iterdir", delayed):
        batch = scan({"one": a, "two": b}, timeout_seconds=.1)
        assert b in touched
        try:
            assert batch.checks == ()
            assert batch.diagnostic.reason == "timeout"
            assert batch.diagnostic.source == "local_archive"
        finally:
            unblocked.set()
            assert completed.wait(1)
    assert batch.checks == ()


@pytest.mark.parametrize("threshold", [0, -1, True, 1.5])
def test_bad_threshold_rejected_before_io(tmp_path, threshold):
    with pytest.raises(ValueError):
        scan({"one": tmp_path}, (UNV,), min_files=threshold)

def test_root_beneath_symlink_and_bucket_link_are_not_traversed(tmp_path):
    actual = tmp_path / "actual"
    record(unv_path_builder(actual/"child", UNV.uid, T), "actual", T)
    alias = tmp_path / "alias"
    alias.symlink_to(actual, target_is_directory=True)
    assert scan({"one": alias/"child"}, (UNV,)).checks[0].reason == "source_unavailable"
    root = tmp_path / "regular"
    bucket = unv_path_builder(root, UNV.uid, T)
    bucket.parent.mkdir(parents=True)
    bucket.symlink_to(unv_path_builder(actual/"child", UNV.uid, T), target_is_directory=True)
    assert scan({"one": root}, (UNV,)).checks[0].reason == "source_unavailable"
