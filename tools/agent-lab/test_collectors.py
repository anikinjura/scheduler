"""TZ-03 acceptance: actual task mains, virtual paths, SQLite; no external effects."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

from run_lab import install_guard, prepare_config
from pipeline_store import Store
from collector_bridge import CameraSink, LocalDiagnostics


def run(root):
    # Guard stays installed; CLI process exits after this session.
    # Open paths before installation; every subsequent mutation must stay here.
    prepare_config(root, "LAB-001")
    install_guard(root, lambda *_args, **_kw: None)
    from config import base_config
    base_config.LOGS_DIR = root / "logs"
    base_config.REPORTS_DIR = root / "reports"
    base_config.PATH_CONFIG.update(LOGS_ROOT=base_config.LOGS_DIR, REPORTS_ROOT=base_config.REPORTS_DIR)
    assert base_config.ENV_MODE == "test"
    from camera_lab import run as camera_run
    from health_lab import run as health_run
    from scheduler_runner.tasks.cameras.camera_collector import check_camera
    from unittest.mock import patch

    store = Store(root)
    diag = LocalDiagnostics(store, node_code="PC-LAB")
    sink = CameraSink(store, diag, agent_code="AG-LAB", point_code="PVZ-LAB",
                      device_codes={"unv_lab": "CAM-1", "xiaomi_lab": "CAM-2"},
                      validity_ms=300000, refresh_ms=200000)
    def silent(*_a, **_kw):
        pass
    (root / "camera").mkdir()
    camera_run(root / "camera", silent, collect_checks=sink, collect_opening=diag.record)
    from scheduler_runner.tasks.cameras.VideoMonitorScript import unv_path_builder
    health_run(root / "health", silent, collect_health=diag.record)

    with store.connect() as db:
        samples = [json.loads(row[0]) for row in db.execute(
            "SELECT body FROM technical_measurement ORDER BY observed_ms, entity_key")]
        messages = [json.loads(row[0]) for row in db.execute("SELECT payload_json FROM outbox")]
    assert len(samples) == 16 and {sample["source"] for sample in samples} == {"local_archive"}
    assert {sample["deviceCode"] for sample in samples} == {"CAM-1", "CAM-2"}
    assert [sample["reason"] for sample in samples if sample["deviceCode"] == "CAM-2"] == [
        "fresh", "stale", "stale", "stale", "lag_tolerated", "lag_tolerated", "source_unavailable", "fresh",
    ]
    assert [sample["reason"] for sample in samples if sample["deviceCode"] == "CAM-1"] == [
        "fresh", "stale", "stale", "stale", "lag_tolerated", "lag_tolerated", "lag_tolerated", "fresh",
    ]
    assert all(sample["value"] is None for sample in samples if sample["reason"] == "source_unavailable")
    assert all("evidenceAt" in sample for sample in samples if sample["reason"] in ("fresh", "lag_tolerated"))
    assert [result["status"] for result in sink.results].count("duplicate") == 2
    assert {msg["source"] for msg in messages} == {"local_archive"}
    # No cloud sample with default config and no source timeout translated to false.
    with store.connect() as db:
        data = [json.loads(row[0]) for row in db.execute("SELECT payload FROM diagnostic")]
        assert db.execute("SELECT count(*) FROM boot").fetchone()[0] == 4
    assert len(list(root.glob("*.sqlite"))) == 1
    limited = [row for row in data if row.get("reason") == "probe_limited"]
    assert len(limited) == 1
    assert all(d["smart_availability"] == "unknown" for d in limited[0]["disks"])
    assert limited[0]["task_last_result"]["task_system_result"] is None
    assert {row["reason"] for row in data if row["kind"] == "health_diagnostic"} == {"timeout", "probe_error"}
    assert any(row.get("reason") == "timeout" and row.get("source") == "cloud_archive" and
               row.get("device_code") is None for row in data)
    assert "LAB-PC-01" not in repr(data) and "LAB-SYSTEM" not in repr(data) and "denied: do not persist" not in repr(data)
    cases = root / "volume"
    now = datetime(2026, 3, 7, 9, 10, tzinfo=timezone.utc)
    folder = unv_path_builder(cases, "fixture", now)
    (folder / "just-a-folder").mkdir(parents=True)
    check = lambda: check_camera("unv_lab", "local_archive", cases, "fixture", unv_path_builder,
                                  ("unv_camera", 2), 1, 2, now)
    val = check()
    assert val.reason == "missing" and val.value is False and val.file_count == 0
    with patch.object(Path, "iterdir", side_effect=PermissionError):
        val = check()
        assert val.reason == "source_unavailable" and val.value is None
    print("PASS: structured camera/health checks and SQLite restrictions, no native Windows")

if __name__ == "__main__":
    # Explicit directory allows guard to remain active until process exit.
    if len(sys.argv) != 2:
        raise SystemExit("usage: test_collectors.py NEW_SANDBOX_DIRECTORY")
    target = Path(sys.argv[1]).resolve()
    target.mkdir(mode=0o700, parents=True, exist_ok=False)
    run(target)
