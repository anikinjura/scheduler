"""TZ-04 acceptance against the actual SQLite queue; no external I/O."""
from email.utils import formatdate
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from delivery import Policy, Response, Sender
from fake_receipt import FakeReceipt, Fault
from pipeline_contract import stamp
from pipeline_store import Store


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.local = self.root / "agent.sqlite"
        self.remote = self.root / "ingress.sqlite"
        self.store = Store(self.root.resolve())
        self.ids = {}
        self.now = 1_800_000_000_000
        def forbidden(*_args, **_kwargs):
            raise AssertionError("offline test attempted network")
        socket_guard = patch("socket.socket", forbidden)
        socket_guard.start()
        self.addCleanup(socket_guard.stop)

    def fake(self, *faults):
        return FakeReceipt(self.remote, agent="agent-lab", faults=faults)

    def sender(self, fake, **kwargs):
        return Sender(kwargs.pop("store", self.store), fake, lambda: self.now,
                      jitter=lambda: 1.0, **kwargs)

    def add(self, *keys):
        for key in keys:
            sample = {
                "sampleId": key,
                "agentCode": "agent-lab", "pickupPointCode": "pvz-lab", "deviceCode": key,
                "metricCode": "cameraRecordingFresh", "source": "local_archive",
                "value": True, "quality": "good", "reason": "fresh",
                "observedAt": stamp(self.now), "validUntil": stamp(self.now + 600_000),
            }
            result = self.store.record(sample, self.now, 120_000)
            self.ids[key] = result["message"]["messageId"]

    def row(self, key):
        with closing(sqlite3.connect(self.local)) as con:
            con.row_factory = sqlite3.Row
            return dict(con.execute("SELECT * FROM outbox WHERE message_id=?", (self.ids[key],)).fetchone())

    def test_idle_and_independent_schedule(self):
        sender = self.sender(lambda *_args, **_kwargs: self.fail("idle queue sent a request"))
        reports = []
        sender.run(lambda ms: setattr(self, "now", self.now + ms),
                   lambda: len(reports) == 2, reports.append)
        self.assertEqual(reports, [{"claimed": 0}, {"claimed": 0}])

    def test_partial_unknown_and_duplicate_receipt_ids(self):
        self.add("msg-a", "msg-b", "msg-c")
        endpoint = self.fake(Fault(omit=frozenset({self.ids["msg-a"]}), extra=(
            {"messageId": "unexpected", "status": "accepted", "receiptId": "other"},
            {"messageId": self.ids["msg-b"], "status": "accepted", "receiptId": "bad-dup"},
        )))
        sender = self.sender(endpoint)
        res = sender.cycle()
        self.assertEqual((res["acked"], res["pending"], res["unknown_receipts"],
                          res["repeated_receipts"]), (1, 2, 1, 1))
        self.assertEqual(self.row("msg-a")["last_error_code"], "missing_receipt")
        self.assertEqual(self.row("msg-b")["last_error_code"], "invalid_receipt")
        self.assertEqual(endpoint.count(), 3)
        self.now += 1_000
        self.assertEqual(sender.cycle()["acked"], 2)
        self.assertEqual(endpoint.count(), 3)

    def test_accepted_without_durable_receipt_does_not_close(self):
        self.add("msg-a")
        sender = self.sender(lambda _body, **_: Response(200, json.dumps({"receipts": [{"messageId": self.ids["msg-a"], "status": "accepted"}]}).encode()))
        self.assertEqual(sender.cycle()["pending"], 1)
        self.assertEqual(self.row("msg-a")["last_error_code"], "invalid_receipt")

    def test_lost_response_restart_stable_bytes_and_remote_conflict(self):
        self.add("msg-a")
        endpoint = self.fake(Fault("lost"))
        bodies = []
        def transport(body, **kwargs):
            bodies.append(body)
            return endpoint(body, **kwargs)
        self.assertEqual(self.sender(transport).cycle()["pending"], 1)
        self.assertEqual(endpoint.count(), 1)
        self.now += 1_000
        endpoint = self.fake()
        self.assertEqual(self.sender(transport, store=Store(self.root.resolve())).cycle()["acked"], 1)
        self.assertEqual(bodies[0], bodies[1])
        request = json.loads(bodies[0])
        request["messages"][0]["revision"] += 1
        result = endpoint(json.dumps(request).encode(), timeout_ms=1000)
        self.assertEqual(json.loads(result.body)["receipts"][0]["status"], "conflict")
        self.assertEqual(endpoint.count(), 1)

    def test_expired_after_claim_second_worker_owns_and_rejects_late_ack(self):
        self.add("msg-a")
        first = self.store.claim(self.now, 1, 5_000)[0]
        other = Store(self.root.resolve())
        self.assertEqual(self.sender(self.fake(), store=other).cycle()["claimed"], 0)
        self.now += 5_001
        self.assertFalse(self.store.settle(self.ids["msg-a"], first["lease_token"], "acked", self.now,
                                           receipt_id="old"))
        self.assertEqual(self.sender(self.fake(), store=other).cycle()["acked"], 1)
        self.assertFalse(self.store.settle(self.ids["msg-a"], first["lease_token"], "acked", self.now,
                                           receipt_id="older"))
        self.assertNotEqual(self.row("msg-a")["receipt_id"], "old")
        self.assertEqual(self.row("msg-a")["attempts"], 2)

    def test_retry_rejection_auth_and_rate_limit(self):
        self.add("msg-a", "msg-b", "msg-c")
        endpoint = self.fake(Fault("status", status=401), Fault("status", status=429, retry_after="5"),
                             Fault(retry=frozenset({self.ids["msg-a"]}), reject=frozenset({self.ids["msg-b"]})))
        policy = Policy(config_pause_ms=2_000)
        sender = self.sender(endpoint, policy=policy)
        self.assertEqual(sender.cycle()["pending"], 3)
        self.assertEqual(self.row("msg-a")["last_error_code"], "auth_configuration")
        self.assertTrue(sender.cycle()["paused"])
        self.now += 2_000
        self.assertEqual(sender.cycle()["pending"], 3)
        self.assertEqual(self.row("msg-a")["retry_at_ms"], self.now + 5_000)
        self.now += 5_000
        res = sender.cycle()
        self.assertEqual((res["pending"], res["acked"], res["quarantined"]), (1, 1, 1))
        self.assertEqual(self.row("msg-b")["last_error_code"], "unknown_device")
        self.now += 4_000
        self.assertEqual(sender.cycle()["acked"], 1)

    def test_backoff_cap_and_http_date(self):
        self.add("msg-a")
        endpoint = self.fake(Fault("status", status=503), Fault("status", status=503),
                             Fault("status", status=429, retry_after=formatdate(self.now/1000+12, usegmt=True)))
        sender = self.sender(endpoint, policy=Policy(retry_max_ms=1_500))
        first = self.sender(endpoint, store=Store(self.root.resolve()), policy=sender.policy)
        self.assertEqual(first.cycle()["pending"], 1)
        self.assertEqual(self.row("msg-a")["retry_at_ms"], self.now + 1_000)
        self.now += 1_000
        self.assertEqual(sender.cycle()["pending"], 1)
        self.assertEqual(self.row("msg-a")["retry_at_ms"], self.now + 1_500)
        self.now += 1_500
        self.assertEqual(sender.cycle()["pending"], 1)
        self.assertEqual(self.row("msg-a")["retry_at_ms"], self.now + 9_500)
        self.now += 9_500
        self.assertEqual(sender.cycle()["acked"], 1)

    def test_concurrent_writer_and_drain_bounded_after_outage(self):
        self.add("msg-a", "msg-b")
        endpoint = self.fake(Fault("network"))
        sender = self.sender(endpoint)
        self.assertEqual(sender.cycle()["pending"], 2)
        self.now += 1_000
        recorded = []
        def transport(body, **kwargs):
            self.assertLessEqual(len(body), 600)
            if not recorded:
                # A second connection executes a write while sender is in the transport.
                self.add("msg-c")
            recorded.append(len(json.loads(body)["messages"]))
            return endpoint(body, **kwargs)
        sender = self.sender(transport, store=Store(self.root.resolve()), policy=Policy(batch_bytes=600))
        for _ in range(3):
            self.assertEqual(sender.cycle()["acked"], 1)
        self.assertEqual(recorded, [1, 1, 1])
        self.assertEqual(endpoint.count(), 3)


if __name__ == "__main__":
    unittest.main()
