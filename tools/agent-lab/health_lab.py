"""Offline case-driven rehearsal of the actual scheduler health CLI."""
from datetime import datetime, timedelta, timezone
from subprocess import TimeoutExpired
import ast
import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch


def _write(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stamp(t):
    return t.isoformat(timespec="seconds")


def _probe(now, boot, bad, limited=False):
    counts = dict(unexpected_shutdowns=2, bugchecks=1, whea_errors=1,
                  disk_errors=2, ntfs_errors=1, display_resets=1) if bad else dict(
                  unexpected_shutdowns=0, bugchecks=0, whea_errors=0,
                  disk_errors=0, ntfs_errors=0, display_resets=0)
    disks = [
        dict(disk_number=0, serial="LAB-SYSTEM", model="Synthetic SSD", media_type="SSD",
             bus_type="NVMe", size_gb=256, volumes="C", health_status="Healthy",
             operational_status="OK", predict_failure=None if limited else False,
             temperature_c=None if limited else 39, power_on_hours=100,
             smart={} if limited else {"187": {"raw": 65536}}),
        dict(disk_number=1, serial="LAB-ARCHIVE", model="Synthetic HDD", media_type="HDD",
             bus_type="SATA", size_gb=1000, volumes="D", health_status="Warning" if bad else "Healthy",
             operational_status="Degraded" if bad else "OK",
             predict_failure=None if limited else bad,
             temperature_c=None if limited else (56 if bad else 36), power_on_hours=200,
             smart={} if limited else {str(k): {"raw": v, "value": 100, "worst": 100}
                for k, v in {5: 2, 187: 65536, 197: 2 if bad else 0,
                            198: 1 if bad else 0, 199: 3 if bad else 0}.items()})]
    return dict(probe_version=1, collected_at=_stamp(now), elevated=not limited,
        limited=["smart: access denied"] if limited else [],
        system=dict(computer_name="LAB-PC-01", os_version="Windows fixture", boot_time=_stamp(boot),
                    uptime_hours=round((now - boot).total_seconds() / 3600, 1),
                    cpu="Synthetic 4-core", ram_gb=16),
        volumes=[dict(letter="C", label="System", size_gb=256, free_gb=8 if bad else 100,
                      free_pct=3.1 if bad else 39.1, health="Healthy"),
                 dict(letter="D", label="Archive", size_gb=1000, free_gb=700, free_pct=70, health="Healthy")],
        disks=disks, events={"window_hours": 24, **counts},
        tasks=[dict(name="\\Задачи " + task, found=not (limited and task == "system"),
                    state="Ready", last_run=_stamp(now - timedelta(hours=1)),
                    last_result=1 if bad and task == "camera" else 0,
                    run_level="Highest" if task == "system" else "LeastPrivilege")
               for task in ("operator", "camera", "system")])


def _logs(root, now, config):
    at = now - timedelta(hours=1)
    day = str(at.date())
    ts = at.strftime("%Y-%m-%d %H:%M:%S")
    user, name = config["KPI_UPLOAD_LOG"]
    p = root / user / name / (day + ".log")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(ts + " KPI_UPLOAD_STATS rows=2 failed=0\n", encoding="utf-8")
    for links in config["TRACKED_TASK_LOGS"].values():
        for user, task in links:
            p = root / user / task / (day + ".log")
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(f"{ts} Задача '{task}' успешно завершена\n", encoding="utf-8")


def run(root: Path, emit, *, collect_health=None):
    from scheduler_runner.tasks.system import HealthMonitorScript as health
    # Read the real output schema as literal data, without importing SDK or credentials.
    sheet_file = Path(health.__file__).parent / "config" / "health_sheets_config.py"
    tree = ast.parse(sheet_file.read_text(encoding="utf-8"), filename=str(sheet_file))
    names = {"HEALTH_COLUMNS", "HEALTH_KEY_COLUMNS", "DISK_COLUMNS", "DISK_KEY_COLUMNS"}
    columns = {n.targets[0].id: ast.literal_eval(n.value) for n in tree.body
               if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)
               and n.targets[0].id in names}
    assert set(columns) == names
    def table(name, prefix):
        return SimpleNamespace(worksheet_name=name,
            columns=[SimpleNamespace(name=c) for c in columns[prefix + "_COLUMNS"]],
            unique_key_columns=columns[prefix + "_KEY_COLUMNS"])
    sheet_module = "scheduler_runner.tasks.system.config.health_sheets_config"
    sheets = SimpleNamespace(HEALTH_SHEETS_CONFIG={
        "SPREADSHEET_ID": "SYNTHETIC", "CREDENTIALS_PATH": "SYNTHETIC",
        "TABLES": [table("PVZ_HEALTH", "HEALTH"), table("PVZ_DISK_HEALTH", "DISK")],
    })

    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    state = root / "alert_state.json"
    shared_logs = root / "synthetic_logs"
    config = dict(health.SCRIPT_CONFIG, LOGS_ROOT=str(shared_logs))
    t0 = datetime(2026, 12, 20, 13, 10)
    regular_boot = t0.replace(hour=8, minute=51)
    cases = [
        ("normal", t0, regular_boot, False, False),
        ("fault", t0 + timedelta(days=2), t0 + timedelta(days=2, minutes=-14), True, False),
        ("same_fault", t0 + timedelta(days=2, minutes=5), t0 + timedelta(days=2, minutes=-14), True, False),
        ("recovered", t0 + timedelta(days=3), t0 + timedelta(days=3, hours=-4), False, False),
        ("limited", t0 + timedelta(days=3, minutes=15), t0 + timedelta(days=3, hours=-4), False, True),
    ]
    notices, records = {}, {}
    logger = logging.Logger("scheduler-health-lab")
    logger.addHandler(logging.NullHandler())

    for case, now, boot, bad, limited in cases:
        fixture = _probe(now, boot, bad, limited)
        fixture_path = root / case / "probe.json"
        _write(fixture_path, fixture)
        output_path = root / case / "health.json"
        if case in {"normal", "recovered", "limited"}:
            _logs(shared_logs, now, config)
        delivered = []

        def fixture_subprocess(command, **_):
            if (not isinstance(command, list) or not command or command[0] != "powershell.exe"
                or "-File" not in command or not command[command.index("-File") + 1].endswith("health_probe.ps1")):
                raise AssertionError("Unexpected subprocess in isolated health run")
            # Exercise the actual stdout decoder/parser, including Windows BOM.
            return SimpleNamespace(returncode=0, stderr=b"", stdout=fixture_path.read_text(
                encoding="utf-8").encode("utf-8-sig"))

        def synthetic_git(repo, args, timeout):
            if args[0] == "rev-parse":
                return "1111111" if bad else "2222222"
            if args[0] == "ls-remote":
                return "2222222\trefs/heads/main"
            raise AssertionError("Unexpected git call")

        def fake_upload_rows(rows, table, credentials, spreadsheet, log):
            cols = [c.name for c in table.columns]
            emit("health", "would_upsert_sheets", case=case, sheet=table.worksheet_name,
                 keys=list(table.unique_key_columns), rows=health.rows_for_sheet(rows, cols))
            delivered.append(table.worksheet_name)
            return {"success": True, "uploaded_records": len(rows)}

        def fake_notify(message, log):
            notices.setdefault(case, []).append(message)
            emit("health", "would_notify_vk", case=case, message=message)
            return {"success": True}

        class Frozen(datetime):
            @classmethod
            def now(cls, tz=None):
                return now if tz is None else now.replace(tzinfo=tz)

        args = SimpleNamespace(hours=24, output=str(output_path), state_file=str(state),
              no_upload=False, spreadsheet_id="SYNTHETIC", no_jitter=True, no_notify=False,
              detailed_logs=False)
        with (patch.object(health, "datetime", Frozen),
              patch.object(health, "SCRIPT_CONFIG", config),
              patch.object(health, "PVZ_ID", "LAB-PVZ-01"),
              patch.object(health, "parse_arguments", return_value=args),
              patch.object(health, "configure_logger", return_value=logger),
              patch.object(health, "subprocess", SimpleNamespace(run=fixture_subprocess)),
              patch.object(health, "_git", side_effect=synthetic_git),
              patch.object(health, "ensure_worksheets", return_value=None),
              patch.object(health, "upload_rows", side_effect=fake_upload_rows),
              patch.object(health, "send_alert_message", side_effect=fake_notify),
              patch.dict(sys.modules, {sheet_module: sheets})):
            health.main(collect_health=collect_health, collector_tz=timezone.utc)

        out = json.loads(output_path.read_text(encoding="utf-8"))
        records[case] = out["health"]
        assert delivered == ["PVZ_HEALTH", "PVZ_DISK_HEALTH"], delivered
        assert out["health"]["boot_time"] == fixture["system"]["boot_time"]
        assert out["health"]["uptime_hours"] == fixture["system"]["uptime_hours"]
        assert out["health"]["ram_gb"] == 16
        assert out["disks"][0]["smart_187_reported_uncorrectable"] == (None if limited else 0)
        emit("health", "observed", case=case, status=out["health"]["status"],
             alerts=out["health"]["alerts"], boot_time=out["health"]["boot_time"],
             uptime_hours=out["health"]["uptime_hours"], probe_limited=out["health"]["probe_limited"])

    expected = {"LOW_SPACE_C", "UNEXPECTED_SHUTDOWN", "WHEA", "DISK_IO_ERRORS",
                "TASK_FAILED", "DISK_HOT", "COPY_STALE", "REPORTS_STALE"}
    assert records["normal"]["status"] == "ok", records["normal"]
    assert records["fault"]["status"] == "critical", records["fault"]
    assert all(code in records["fault"]["alerts"] for code in expected), records["fault"]["alerts"]
    assert records["recovered"]["status"] == "ok"
    assert records["limited"]["task_system_result"] is None
    assert "smart" in records["limited"]["probe_limited"]
    assert set(notices) == {"fault", "recovered"}, notices
    assert len(notices["fault"]) == len(notices["recovered"]) == 1

    if collect_health is not None:
        for timed_out in (False, True):
            def failed(*args, **kwargs):
                if timed_out:
                    raise TimeoutExpired("fixture", 1)
                return SimpleNamespace(returncode=1, stdout=b"", stderr=b"denied: do not persist")
            with (patch.object(health, "subprocess", SimpleNamespace(run=failed, TimeoutExpired=TimeoutExpired)),
                  patch.object(health, "parse_arguments", return_value=args),
                  patch.object(health, "configure_logger", return_value=logger)):
                try:
                    health.main(collect_health=collect_health, collector_tz=timezone.utc)
                except SystemExit as exc:
                    assert exc.code == 1
                else:
                    raise AssertionError("ProbeError was not actionable")

    # Candidate future observations, deliberately not fed as current production contract.
    future = {
        "fixture_only": True, "time_basis": "fixed synthetic UTC+03:00",
        "scenarios": [
            {"case": "cold_boot", "boot_at": "2026-12-20T08:51:00+03:00", "actor": None},
            {"case": "sleep_wake", "boot_at": "2026-12-20T08:51:00+03:00",
             "resume_at": "2026-12-20T11:15:00+03:00", "actor": None},
            {"case": "unexpected_reboot", "boot_at": "2026-12-20T12:56:00+03:00",
             "previous_boot_at": "2026-12-20T08:51:00+03:00", "actor": None},
            {"case": "already_on_at_shift", "boot_at": "2026-12-19T21:00:00+03:00",
             "operator_login_at": "2026-12-20T08:57:00+03:00", "actor": "synthetic_operator"},
        ],
        "candidate_metrics": {"available_ram_gb": 3.5, "cpu_pct": 12,
            "network_online": False, "archive_reachable": False, "queue_depth": 7},
        "rule": "Do not infer a person or attendance from boot or resume alone; correlate explicit operator activity."
    }
    _write(root / "future_metrics.json", future)
    emit("health", "future_fixture_only", **future)
    emit("health", "checks_passed", scenarios=len(cases), simulated_sheet_writes=2 * len(cases),
         simulated_vk_messages=sum(map(len, notices.values())), real_os_queries=0, external_writes=0)
