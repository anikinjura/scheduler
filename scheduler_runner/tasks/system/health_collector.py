"""Local-only structured observations from Windows health/opening probes."""
from datetime import datetime, timezone
from math import isfinite


def utc_time(value, tz=None):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
        if dt.tzinfo is None and tz is not None:
            dt = dt.replace(tzinfo=tz)
        return dt.astimezone(timezone.utc).isoformat(timespec="seconds")
    except (AttributeError, ValueError, OverflowError):
        return None


def number(value):
    return value if type(value) is int or (type(value) is float and isfinite(value)) else None


_COUNTERS = ("unexpected_shutdowns", "bugchecks", "whea_errors", "disk_errors",
             "ntfs_errors", "display_resets")
_SMART = ("smart_5_reallocated", "smart_197_pending", "smart_198_offline_uncorrectable",
          "smart_187_reported_uncorrectable", "smart_199_crc_errors")
_TASKS = ("task_operator_result", "task_camera_result", "task_system_result")


def normalize_health(row, disks, probe, tz=None):
    """Call only after the actual health summary and rule evaluation."""
    normalized_disks = []
    limited = bool(probe.get("limited")) or probe.get("elevated") is not True
    for ordinal, disk in enumerate(disks):
        predict_failure = disk.get("predict_failure")
        attrs = {f: number(disk.get(f)) for f in _SMART}
        supported = type(predict_failure) is bool or any(v is not None for v in attrs.values())
        normalized_disks.append({
            "ordinal": ordinal, "smart_availability": "measured" if supported else "unknown",
            "predict_failure": predict_failure if type(predict_failure) is bool else None,
            "temperature_c": number(disk.get("temperature_c")), "smart": attrs,
        })
    # Events are window snapshots, never individual independent events.
    return {
        "kind": "health_snapshot",
        "source": "windows_health_probe",
        "observed_at": utc_time(row.get("collected_at"), tz),
        "quality": "degraded" if limited else "good",
        "reason": "probe_limited" if limited else "sampled",
        "boot_at": utc_time(row.get("boot_time"), tz),
        "uptime_hours": number(row.get("uptime_hours")),
        "ram_capacity_gb": number(row.get("ram_gb")),
        "volume_free": {drive: {"gb": number(row.get(drive + "_free_gb")),
                                "pct": number(row.get(drive + "_free_pct"))} for drive in ("c", "d")},
        "event_window": {"hours": number(row.get("events_window_hours")),
                         "snapshot": {f: number(row.get(f)) for f in _COUNTERS}},
        "task_last_result": {f: number(row.get(f)) for f in _TASKS},
        "disks": normalized_disks,
    }


def probe_failure(now, timed_out, tz=None):
    return {"kind": "health_diagnostic", "source": "windows_health_probe",
            "observed_at": utc_time(now, tz), "quality": "unknown",
            "reason": "timeout" if timed_out else "probe_error"}


def opening_evidence(boot, wake, tz=None):
    """Independent host evidence, not employee presence or shift start."""
    return {"kind": "opening_evidence", "source": "windows_opening_probe",
            "boot_at": utc_time(boot, tz), "wake_at": utc_time(wake, tz)}
