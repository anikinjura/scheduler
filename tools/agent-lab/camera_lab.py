"""Offline harness for the upstream camera jobs; no real camera/Windows access."""
from __future__ import annotations

import datetime as dt_module
import importlib
import importlib.util
import logging
import os
import random
import sys
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

_DOMAIN = "scheduler_runner.tasks.cameras."
_CAMS = {
    "склад": [{"id": "unv_lab", "uid": "sklad", "root_key": "default"}],
    "клиентская зона": [{"id": "xiaomi_lab", "uid": "xiaomi_labsample", "root_key": "second"}],
}


def _require(test, detail):
    if not test:
        raise AssertionError(detail)


def _main(module, args, **kwargs):
    with patch.object(sys, "argv", [module.__name__, *args]):
        try:
            module.main(**kwargs)
            return 0
        except SystemExit as exc:
            return exc.code


def _generator(source_root):
    spec = importlib.util.spec_from_file_location(
        "_lab_upstream_camera_generator",
        source_root / "tests/TestEnvironment/create_detailed_camera_structure_standalone.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _fixture_instant(wall_time):
    # Archive labels use local civil time, and the legacy check reads mtime as local.
    # Convert that same civil time for the structured collector's UTC age calculation.
    return wall_time.astimezone()


def _stamp(path, mtime):
    stamp = _fixture_instant(mtime).timestamp()
    os.utime(path, (stamp, stamp))


def _generate(generator, path, when, cameras, logger, *, written=None, prefix=False):
    """Reuse the archive generator's layout but use empty files and controlled mtimes."""
    path.mkdir(parents=True, exist_ok=True)
    tag = when.strftime("%Y%m%d")

    def empty(file, _):
        stub = Path(file)
        with stub.open("wb"):
            pass
        _stamp(stub, written or when)

    with patch.object(generator, "create_sample_file", empty), patch.object(generator, "random", random.Random(42)):
        generator.create_detailed_camera_structure(
            str(path), "LAB_PVZ", tag, tag, when.hour, when.hour, cameras,
            include_pvz_in_path=prefix, logger=logger,
        )


def run(root: Path, emit, at: datetime | None = None, *, collect_checks=None, collect_opening=None):
    """Run all five actual camera main functions inside a fresh child of root."""
    from config import base_config
    import scheduler_runner

    _require(base_config.ENV_MODE == "test", "camera lab requires external ENV_MODE=test")
    root = Path(root).resolve(strict=True)
    box = Path(tempfile.mkdtemp(prefix="camera-", dir=root))
    repo = Path(scheduler_runner.__file__).resolve().parent.parent
    d1, d2, o, rem = (box / p for p in ("D", "D_second", "O", "REMOVABLE"))
    archive = o / "LAB_PVZ"
    d1.mkdir()
    d2.mkdir()
    rem.mkdir()
    # Upstream stores local civil time; use one fixture calendar independently of wall time.
    at = (at or datetime(2026, 3, 7, 9, 10)).replace(tzinfo=None, microsecond=0)
    clock = at.replace(hour=9, minute=0, second=0)

    class FrozenDate(date):
        @classmethod
        def today(cls):
            return at.date()

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return at if tz is None else at.astimezone(tz)

    logger = logging.getLogger("camera_test_lab")
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    messages = []
    feedback = {"accepted": True}

    def deliver(message, *args, **kwargs):
        messages.append(message)
        emit("cameras", "local_notification", text=message.replace(str(box), "<lab>"), accepted=feedback["accepted"])
        return feedback["accepted"]

    # Prevent any real transport even during import; per-module notifier hooks below
    # preserve the actual job decision/formatting and its boolean success behavior.
    fake = ModuleType("scheduler_runner.utils.notifications")
    def blocked(*a, **k):
        raise AssertionError("Unexpected external notification in camera test")
    fake.send_notification = blocked
    saved_transport = sys.modules.get(fake.__name__)
    sys.modules[fake.__name__] = fake
    try:
        video, opening, cloud, copy, cleanup = (
            importlib.import_module(_DOMAIN + name) for name in
            ("VideoMonitorScript", "OpeningMonitorScript", "CloudMonitorScript", "CopyScript", "CleanupScript")
        )
    finally:
        if saved_transport is None:
            sys.modules.pop(fake.__name__, None)
        else:
            sys.modules[fake.__name__] = saved_transport
    generator = _generator(repo)
    filesystem = importlib.import_module("scheduler_runner.utils.filesystem")
    video_state = box / "video_state.json"
    old = clock - timedelta(hours=4)
    for path, group in ((d1, {"склад": _CAMS["склад"]}), (d2, {"клиентская зона": _CAMS["клиентская зона"]})):
        _generate(generator, path, clock, group, logger)
    _generate(generator, o, clock, _CAMS, logger, prefix=True)
    _require(archive.is_dir(), "standalone generator changed its PVZ layout")
    stubs = [p for p in box.rglob("*") if p.is_file()]
    _require(len(stubs) >= 12 and not any(p.stat().st_size for p in stubs), "archive fixture not zero bytes")
    emit("cameras", "fixture", files=len(stubs), bytes=0, roots=["D", "D_second", "O"])

    cfg = {
        "PVZ_ID": "LAB_PVZ", "CAMERAS": _CAMS,
        "local": {"CHECK_DIR": d1, "LOCAL_ROOTS": {"default": d1, "second": d2}, "STATE_FILE": video_state,
                  "MAX_LOOKBACK_HOURS": 2, "REMIND_HOURS": 3, "TASK_NAME": "VideoMonitorScript_local",
                  "USER": "camera", "DETAILED_LOGS": False},
        "network": {"CHECK_DIR": archive, "MAX_LOOKBACK_HOURS": 24, "TASK_NAME": "VideoMonitorScript_network",
                    "USER": "camera", "DETAILED_LOGS": False},
    }

    def scan(scenario, when, status=0):
        _require(_main(video, ["--check_type", scenario, "--current-time", when.isoformat()],
                       collect_checks=collect_checks, collector_tz=_fixture_instant(when).tzinfo) == status,
                 f"{scenario} video monitor error")

    with patch.multiple(video, SCRIPT_CONFIG=cfg, configure_logger=lambda **_: logger, send_telegram_notification=deliver):
        scan("local", clock)
        if collect_checks is not None:
            scan("local", clock)  # same logical sample, not a second revision
        scan("network", clock)
        _require(not messages, "fresh fixture caused notification")
        # No files for the upcoming window. mtime of current files is also too old by this scan.
        loss = clock + timedelta(hours=3)
        scan("local", loss)
        _require(len(messages) == 1 and "отсутствуют" in messages[-1], "loss not notified")
        scan("local", loss + timedelta(minutes=5))
        _require(len(messages) == 1, "duplicate alert not suppressed")
        reminder = loss + timedelta(hours=3, minutes=1)
        scan("local", reminder)
        _require(len(messages) == 2 and "по-прежнему" in messages[-1], "loss reminder not emitted")
        # Delayed file writes: folder date is four hours older than the simulated mtime.
        _generate(generator, d1, old, {"склад": _CAMS["склад"]}, logger, written=reminder)
        _generate(generator, d2, old, {"клиентская зона": _CAMS["клиентская зона"]}, logger, written=reminder)
        # Ensure delayed files are in the most recent *existing* folder per camera:
        # remove original (newer by name) generated hour, but not any user files.
        for p in video.unv_path_builder(d1, "sklad", clock).iterdir():
            p.unlink()
        for p in video.xiaomi_path_builder(d2, "xiaomi_labsample", clock).iterdir():
            p.unlink()
        video.unv_path_builder(d1, "sklad", clock).rmdir()
        video.xiaomi_path_builder(d2, "xiaomi_labsample", clock).rmdir()
        # UNV skips its empty newer date folder only if date differs; fixture's old hour is same date.
        feedback["accepted"] = False
        scan("local", reminder + timedelta(minutes=1))
        _require(len(messages) == 3 and "снова есть" in messages[-1], "delayed writes didn't recover")
        _require(video.load_state(video_state, logger)["missing"], "failed delivery cleared recovery")
        feedback["accepted"] = True
        scan("local", reminder + timedelta(minutes=2))
        _require(len(messages) == 4 and not video.load_state(video_state, logger)["missing"], "recovery retry failed")
        emit("cameras", "video_monitor", local_fresh=True, archive_fresh=True, loss=True, reminder=True,
             duplicate_suppressed=True, delayed_writes=True, recovery_retry=True)
        with patch.object(video, "call_with_timeout", return_value=(False, None)):
            scan("network", clock, 1)
            _require("зависло" in messages[-1], "no video timeout alert")
        if collect_checks is not None:
            with patch.dict(cfg["local"], {"LOCAL_ROOTS": {"default": d1, "second": box / "never-mounted"}}):
                scan("local", reminder + timedelta(minutes=3))
            resumed = reminder + timedelta(minutes=4)
            for path, group in ((d1, {"склад": _CAMS["склад"]}),
                                (d2, {"клиентская зона": _CAMS["клиентская зона"]})):
                _generate(generator, path, resumed, group, logger)
            scan("local", resumed)

    # Actual opening main scans filenames and mtime, with Windows boot/wake boundary injected.
    op = box / "opening"
    op.mkdir()
    frame = op / "08-58-03.jpg"
    frame.touch()
    _stamp(frame, clock)
    boot, wake = clock.replace(hour=8, minute=45), clock.replace(hour=8, minute=53)
    opening_cfg = {"PVZ_ID": "LAB_PVZ", "SEARCH_DIRS": [op], "START_TIME": "08:00:00", "END_TIME": "10:00:00",
                   "USER": "operator", "TASK_NAME": "OpeningMonitorScript", "COMBINED_ANALYSIS_ENABLED": True,
                   "NOTIFICATION_CONNECTION_PARAMS": {"fixture": True}, "PRIORITY_SOURCE": "all"}
    opening_tz = _fixture_instant(at).tzinfo
    with patch.multiple(opening, SCRIPT_CONFIG=opening_cfg, configure_logger=lambda **_: logger,
                        get_system_boot_time=lambda: boot, get_wake_time=lambda: wake, date=FrozenDate,
                        send_telegram_notification=deliver):
        _require(_main(opening, [], collect_opening=collect_opening, collector_tz=opening_tz) == 0, "opening failure")
        _require("08:45:00 (источник: включение компьютера)" in messages[-1], "boot not selected")
        with patch.object(opening, "get_system_boot_time", return_value=None):
            _require(_main(opening, [], collect_opening=collect_opening, collector_tz=opening_tz) == 0 and "08:53:00 (источник: выход из сна)" in messages[-1],
                     "wake not selected when boot unavailable")
        with patch.multiple(opening, get_system_boot_time=lambda: None, get_wake_time=lambda: None):
            _require(_main(opening, [], collect_opening=collect_opening, collector_tz=opening_tz) == 0 and "08:58:03 (источник: камеры)" in messages[-1],
                     "camera frame not selected as fallback")
            frame.unlink()
            _require(_main(opening, [], collect_opening=collect_opening, collector_tz=opening_tz) == 0 and "ни один" in messages[-1].lower(), "missing data warning absent")
    emit("cameras", "opening", boot="08:45:00", wake="08:53:00", first_frame="08:58:03", absent_checked=True)

    # Real cloud test probes a temporary file in a local directory. Inject only the hung timeout.
    cloud_cfg = {"PVZ_ID": "LAB_PVZ", "CHECK_DIR": archive, "STATE_FILE": box / "cloud_state.json",
                 "USER": "camera", "TASK_NAME": "CloudMonitorScript", "DETAILED_LOGS": False,
                 "RETRIES": 1, "DELAY": 0, "PROBE_TIMEOUT_SECONDS": 2, "REMIND_HOURS": 3}
    with patch.multiple(cloud, SCRIPT_CONFIG=cloud_cfg, configure_logger=lambda **_: logger,
                        send_telegram_notification=deliver, datetime=FrozenDatetime):
        _require(_main(cloud, []) == 0, "cloud write probe failed")
        cloud_cfg["CHECK_DIR"] = box / "not-mounted"
        _require(_main(cloud, []) == 1 and "недоступно" in messages[-1], "offline probe mismatch")
        cloud_cfg["CHECK_DIR"] = archive
        _require(_main(cloud, []) == 0 and "снова доступно" in messages[-1], "offline recovery missing")
        with patch.object(cloud, "call_with_timeout", return_value=(False, None)):
            _require(_main(cloud, []) == 1 and "зависло" in messages[-1], "cloud timeout missing")
        _require(_main(cloud, []) == 0 and "снова доступно" in messages[-1], "timeout recovery missing")
    emit("cameras", "cloud_probe", available=True, offline=True, timed_out=True, recovered=True)

    copy_src = box / "copy_source"
    copy_src.mkdir()
    copy_recent, copy_old = copy_src / "fresh.jpg", copy_src / "old.jpg"
    for path, when in ((copy_recent, at), (copy_old, at - timedelta(days=10))):
        path.touch()
        _stamp(path, when)
    copy_cfg = {"INPUT_DIRS": [copy_src], "OUTPUT_DIR": rem, "USER": "operator", "TASK_NAME": "CopyScript",
                "DETAILED_LOGS": False, "MAX_AGE_DAYS": 3, "ON_CONFLICT": "skip", "SHUTDOWN_ENABLED": False}
    with (patch.object(dt_module, "datetime", FrozenDatetime),
          patch.multiple(copy, SCRIPT_CONFIG=copy_cfg, configure_logger=lambda **_: logger,
                         shutdown_computer=blocked, send_failure_notification=deliver)):
        _require(_main(copy, ["--shutdown"]) == 0, "first copy failed")
        _require(_main(copy, ["--shutdown"]) == 0, "second copy failed")
        _require([p.name for p in rem.iterdir()] == ["fresh.jpg"], "age filter/copy conflict mismatch")
        _require(_main(copy, ["--conflict_mode", "rename"]) == 0 and (rem / "fresh_001.jpg").exists(), "rename mismatch")
        with patch.object(copy, "copy_recent_files", return_value={"CopiedFiles": 0, "FileCopyingErrors": 1, "SkippedFiles": 0}):
            _require(_main(copy, []) == 1 and "не скопировано" in messages[-1], "partial copy failure not surfaced")
    emit("cameras", "archive_copy", destination="REMOVABLE", fresh_copied=True, old_skipped=True,
         conflict_skip=True, conflict_rename=True, partial_failure=True, shutdown=False)

    old_day = (clock - timedelta(days=10)).strftime("%Y%m%d")
    new_day = clock.strftime("%Y%m%d")
    old_bucket = archive / "unv_camera" / "sklad" / old_day
    old_bucket.mkdir()
    (old_bucket / "old.jpg").touch()
    new_bucket = archive / "unv_camera" / "sklad" / new_day
    cleanup_cfg = {"local": {"CLEANUP_DIRS": [copy_src], "MAX_AGE_DAYS": 3, "DETAILED_LOGS": False},
                   "network": {"CLEANUP_DIR": archive, "MAX_AGE_DAYS": 3, "DETAILED_LOGS": False, "DATED_FOLDERS": True}}
    fake_clock_module = SimpleNamespace(datetime=FrozenDatetime, timedelta=timedelta)
    with (patch.object(filesystem, "datetime", fake_clock_module),
          patch.multiple(cleanup, SCRIPT_CONFIG=cleanup_cfg, configure_logger=lambda **_: logger)):
        _require(_main(cleanup, ["--input_dir_scenario", "local"]) == 0, "local cleanup exit")
        _require(copy_recent.exists() and not copy_old.exists(), "local cleanup removed wrong file")
        _require(_main(cleanup, ["--input_dir_scenario", "network"]) == 0, "archive cleanup exit")
        _require(new_bucket.exists() and not old_bucket.exists(), "archive cleanup wrong date folder")
    emit("cameras", "retention", local_age=True, archive_date=True, recent_kept=True)
