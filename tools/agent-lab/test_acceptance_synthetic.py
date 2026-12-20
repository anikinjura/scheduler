"""Cross-layer Linux acceptance over actual Store/Sender/Inbox and MockCompose, not Corteza."""
from collections import Counter
import json
import os
from pathlib import Path
import tempfile
import time
import unittest

from compose_delivery import ComposeWorker
from compose_fixture import MockCompose
from delivery import Response, Sender
from pipeline_contract import canonical, key_of, stamp
from pipeline_store import Store
from receiver import Inbox, Receiver, delivery_key

T0 = 1_800_000_000_000
CAMERAS = ("cam-01", "cam-02", "cam-03", "cam-04")
# Test fixture only, not a deployed credential or production URL.
SYNTHETIC_BEARER = "acceptance-synthetic-not-a-credential"
FIXTURE_TTL = 75 * 60_000
REFRESH = 60_000


def signal(key, when, camera=CAMERAS[0], value=True, ttl=FIXTURE_TTL):
    return {"sampleId": key, "agentCode": "agent-acceptance", "pickupPointCode": "site-acceptance",
            "deviceCode": camera, "metricCode": "cameraRecordingFresh", "source": "local_archive",
            "observedAt": stamp(when), "validUntil": stamp(when + ttl), "value": value,
            "quality": "unknown" if value is None else "good",
            "reason": "source_unavailable" if value is None else "fresh" if value else "missing"}


class AcceptanceScenario(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.now = T0
        self.compose = MockCompose()
        self.offline = False
        self.drop_ack = False
        self.resume_same_files()

    def resume_same_files(self):
        self.agent = Store(self.root)
        self.inbox = Inbox(self.root / "inbox.sqlite")
        self.rec = Receiver(
            self.inbox, {SYNTHETIC_BEARER: "agent-acceptance"},
            {"agent-acceptance": ("site-acceptance", True)},
            {("agent-acceptance", "site-acceptance", c, "cameraRecordingFresh", "local_archive")
             for c in CAMERAS}, now=lambda: self.now,
        )
        self.sender = Sender(self.agent, self.transport, lambda: self.now, jitter=lambda: 1.0)
        self.worker = ComposeWorker(self.inbox, self.compose)

    def transport(self, body, *, timeout_ms):
        if self.offline:
            raise TimeoutError("synthetic transport outage")
        status, response = self.rec.handle("Bearer " + SYNTHETIC_BEARER, body)
        if self.drop_ack:
            self.drop_ack = False
            raise TimeoutError("synthetic lost acknowledgment after inbox commit")
        return Response(status, json.dumps(response).encode())

    def deliver_one(self):
        result = self.sender.cycle()
        self.assertEqual(result.get("acked"), 1)
        self.assertEqual(self.worker.tick(), "confirmed")
        row, = [r for r in self.inbox.rows() if r["stage"] == "confirmed"]
        # Durable inbox and confirmed Compose record do not suffice for workflow effect.
        self.assertFalse(self.worker.verify(row["receipt_id"], lambda *_args: False))
        self.assertTrue(self.worker.verify(row["receipt_id"], self.compose.observed))
        return json.loads(row["canonical"])

    def counts(self):
        with self.agent.connect() as db:
            measurements = db.execute("select count(*) from technical_measurement").fetchone()[0]
        return {"local_measurements": measurements,
                "outbox": {k: v["count"] for k, v in self.agent.snapshot().items()},
                "receiver_inbox": dict(Counter(r["stage"] for r in self.inbox.rows())),
                "telemetry_mock": len(self.compose.rows), "workflow_mock": len(self.compose.sessions),
                "state_mock": len(self.compose.projections)}

    def save_evidence(self, name, data):
        if out := os.getenv("TZ08_CASE_ROOT"):
            with (Path(out) / name).open("x", encoding="utf-8") as file:
                file.write(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")

    def test_synthetic_chain_lost_receipt_then_restart_same_db(self):
        phases = []
        def check(name):
            phases.append({"scenario": name, **self.counts()})
        fresh = signal("fresh", self.now)
        fresh_msg = self.agent.record(fresh, self.now, REFRESH)["message"]
        subject = self.compose.subject(fresh_msg)
        self.drop_ack = True
        self.assertEqual(self.sender.cycle()["pending"], 1)
        self.assertEqual(len(self.inbox.rows()), 1)
        self.assertEqual(len(self.compose.rows), 0)
        check("inbox durable; acknowledgment lost")
        self.resume_same_files()
        self.now += 1_000
        self.assertEqual(self.deliver_one(), fresh_msg)
        self.assertEqual(self.compose.state(subject, self.now), ("good", True))
        check("same database reopened; replay acknowledged without a new inbox row")

        for key, value in (("loss", False), ("recovery", True), ("source_unavailable", None)):
            self.now += 60_000
            m = self.agent.record(signal(key, self.now, value=value), self.now, REFRESH)["message"]
            self.assertEqual(self.deliver_one(), m)
            self.assertEqual(self.compose.state(subject, self.now), ("unknown" if value is None else "good", value))
            check(key)

        self.assertEqual(self.agent.record(fresh, self.now, REFRESH)["status"], "duplicate")
        self.assertEqual(self.agent.record(signal("late", T0+10_000), self.now, REFRESH)["status"], "stale")
        check("duplicate and older local sample")
        # Also show the receiver projection correctly handles a distinct, already-formed late delivery.
        older = fresh_msg | {"messageId": "late-wire-fixture", "observedAt": stamp(T0 + 2_000)}
        response = self.transport(canonical({"messages": [older]}).encode(), timeout_ms=1000)
        self.assertEqual(json.loads(response.body)["receipts"][0]["status"], "accepted")
        self.assertEqual(self.worker.tick(), "confirmed")
        late_row, = [r for r in self.inbox.rows() if r["stage"]=="confirmed"]
        self.assertTrue(self.worker.verify(late_row["receipt_id"], self.compose.observed))
        self.assertEqual(self.compose.sessions[delivery_key(older)][2], "old_or_equal")
        self.assertEqual(self.compose.state(subject,self.now),("unknown",None))
        check("late distinct wire message retained; mock state unchanged")

        self.now += 60_000
        self.agent.record(signal("unknown-object", self.now, camera="unassigned"), self.now, REFRESH)
        self.assertEqual(self.sender.cycle()["quarantined"], 1)
        self.assertEqual(len(self.inbox.rows()), 5)
        check("unknown device quarantined without inbox or telemetry write")

        self.now += 60_000
        m2 = self.agent.record(signal("td", self.now, ttl=120_000), self.now, REFRESH)["message"]
        self.assertEqual(self.deliver_one(), m2)
        self.assertEqual(self.compose.state(subject, self.now), ("good", True))
        self.now += 120_000
        self.assertEqual(self.compose.state(subject, self.now), ("unknown", None))
        check("projection expires; no extra telemetry write")
        self.assertEqual(self.compose.posts, 6)
        self.assertEqual(len(self.compose.rows), len(self.compose.sessions))
        self.save_evidence("tz08-scenarios.json", {"surface": "local-mock-not-corteza", "phases": phases})

    def test_synthetic_shift_and_backlog_drain(self):
        # Four devices × 144 samples, deterministic virtual 12-hour shift. Deliberate
        # synthetic gateway outage for six 5-minute slots, then 3 extra short rounds.
        elapsed_write = []
        queued_total = 0
        peak_pending, max_age = 0, 0
        max_db_bytes, max_wal_bytes = 0, 0
        fault_count = 0
        start = time.perf_counter()
        drain_seconds = 0.0
        wait_slots = set(range(60, 66))
        self.offline = False

        def measure_files():
            nonlocal max_db_bytes, max_wal_bytes
            for name in ("agent", "inbox"):
                p, w = self.root / f"{name}.sqlite", self.root / f"{name}.sqlite-wal"
                max_db_bytes = max(max_db_bytes, sum((self.root / f"{k}.sqlite").stat().st_size
                                                   for k in ("agent", "inbox")))
                if w.exists():
                    max_wal_bytes = max(max_wal_bytes, w.stat().st_size)

        def sample_round(slot, sub=0):
            nonlocal queued_total
            for camera in CAMERAS:
                before = time.perf_counter()
                produced = self.agent.record(
                    signal(f"s-{slot}-{sub}-{camera}", self.now, camera, value=(slot+sub)%2==0),
                    self.now, REFRESH)
                elapsed_write.append((time.perf_counter()-before)*1_000)
                queued_total += produced["status"] == "queued"

        # Keep SQLite WAL open for the duration: report observed sizes, not a guessed cap.
        with self.agent.connect():
            for slot in range(144):
                self.now = T0 + slot * 300_000
                self.offline = slot in wait_slots
                sample_round(slot)
                if slot == 65:
                    for sub in range(1,4):
                        self.now += 5_000
                        sample_round(slot,sub)
                state = self.agent.snapshot().get("pending",{})
                peak_pending = max(peak_pending, state.get("count",0))
                max_age = max(max_age, self.now - state["oldest_ms"] if state else 0)
                measure_files()
                started_drain = time.perf_counter()
                if self.offline:
                    fault_count += self.sender.cycle().get("batch_error_transport_error",0)
                    continue
                while self.sender.cycle()["claimed"]:
                    pass
                while self.worker.tick() is not None:
                    pass
                drain_seconds += time.perf_counter() - started_drain
                measure_files()

        final = self.counts()
        self.assertEqual(final["local_measurements"], len(elapsed_write))
        self.assertEqual(final["outbox"], {"acked":queued_total})
        self.assertEqual(final["receiver_inbox"], {"confirmed":queued_total})
        self.assertEqual(final["telemetry_mock"],queued_total)
        self.assertEqual(final["workflow_mock"],queued_total)
        self.assertEqual(final["state_mock"],len(CAMERAS))
        self.assertEqual(self.compose.posts,queued_total)
        self.assertEqual(fault_count,len(wait_slots))
        self.assertGreater(peak_pending,20)
        seconds = time.perf_counter()-start
        sorted_write = sorted(elapsed_write)
        self.save_evidence("tz08-metrics.json",{
            "surface":"linux-synthetic-mock-not-corteza",
            "virtual_shift_hours":12,"cameras":len(CAMERAS),"outage_slots_5m":len(wait_slots),
            "elapsed_seconds":round(seconds,6),"ingest_measurements_per_wall_second":round(len(elapsed_write)/seconds,2),
            "write_p50_ms":round(sorted_write[len(sorted_write)//2],4),
            "write_p95_ms":round(sorted_write[(len(sorted_write)*95+99)//100-1],4),
            "drain_total_wall_seconds":round(drain_seconds,6),
            "peak_pending":peak_pending,"peak_age_unconfirmed_virtual_ms":max_age,
            "combined_peak_db_bytes_observed":max_db_bytes,
            "max_single_wal_bytes_observed":max_wal_bytes,
            "synthetic_transport_timeouts":fault_count,"counts":final,
            "note":"No real HTTP, Windows task, Corteza FINISH or capacity limit tested.",
        })


if __name__ == "__main__":
    unittest.main()
