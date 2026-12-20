"""Opt-in bridges into the v1 camera store and local-only diagnostic sink."""
from hashlib import sha256
import json

from pipeline_contract import METRIC, key_of, stamp, validate_sample


class CameraSink:
    def __init__(self, store, diagnostics, *, agent_code, point_code, device_codes,
                 validity_ms, refresh_ms, enable_cloud=False):
        if len(set(device_codes.values())) != len(device_codes):
            raise ValueError("device codes must be unique")
        self.store = store
        self.diagnostics = diagnostics
        self.agent_code = agent_code
        self.point_code = point_code
        self.device_codes = dict(device_codes)
        self.validity_ms = validity_ms
        self.refresh_ms = refresh_ms
        self.enable_cloud = enable_cloud
        self.results = []

    def __call__(self, checks):
        for check in checks:
            observed = int(check.observed.timestamp() * 1000)
            code = self.device_codes.get(check.camera_id)
            if code is None or (check.source == "cloud_archive" and not self.enable_cloud):
                self.diagnostics.record({
                    "kind": "camera_check", "source": check.source, "observed_at": stamp(observed),
                    "quality": check.quality if code else "unknown",
                    "reason": check.reason if code or check.camera_id is None else "unmapped_device",
                    "device_code": code, "file_count": check.file_count,
                    "evidence_source": "file_mtime" if check.evidence is not None else None,
                })
                continue
            sample = dict(agentCode=self.agent_code, pickupPointCode=self.point_code, deviceCode=code,
                          metricCode=METRIC, source=check.source, value=check.value, quality=check.quality,
                          reason=check.reason, observedAt=stamp(observed), validUntil=stamp(observed + self.validity_ms))
            if check.evidence is not None:
                sample["evidenceAt"] = stamp(int(check.evidence.timestamp() * 1000))
            sample["sampleId"] = sha256((key_of(sample) + ":" + sample["observedAt"]).encode()).hexdigest()
            self.results.append(self.store.record(validate_sample(sample), now_ms=observed, refresh_ms=self.refresh_ms))


class LocalDiagnostics:
    """A local SQLite allowlist, deliberately not the v1 outbox."""
    def __init__(self, store, *, node_code: str):
        self.store = store
        self.path = store.path
        self.node_code = node_code
        with self.store.write() as db:
            db.execute("CREATE TABLE IF NOT EXISTS diagnostic (seq INTEGER PRIMARY KEY, node TEXT, kind TEXT, payload TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS boot (node TEXT, at TEXT, PRIMARY KEY(node, at))")

    def record(self, report):
        with self.store.write() as db:
            db.execute("INSERT INTO diagnostic(node, kind, payload) VALUES(?,?,?)",
                       (self.node_code, report["kind"], json.dumps(report, allow_nan=False, sort_keys=True)))
            if report.get("boot_at"):
                db.execute("INSERT OR IGNORE INTO boot(node, at) VALUES(?,?)", (self.node_code, report["boot_at"]))
