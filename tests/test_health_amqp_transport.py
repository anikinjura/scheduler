"""Synthetic tests: Windows health adapter over the generic AMQP transport."""
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT)]

from scheduler_runner.tasks.system import health_contract as c
from scheduler_runner.tasks.system.health_amqp_transport import HealthAMQPTransport
from scheduler_runner.tasks.system.health_store import HealthStore, timestamp_ms
from scheduler_runner.utils.delivery.sender import Policy, Sender

AGENT, POINT, DEVICE, PVZ = "lab-agent", "lab-point", "lab-host", "117"
STAMP = "2026-12-28T12:00:00.000Z"
NOW = timestamp_ms(STAMP)
SNAPSHOT = {
    "boot_at": "2026-12-28T10:00:00+00:00",
    "uptime_hours": 2.5,
    "volume_free": {"c": {"gb": 70, "pct": 50}, "d": {"gb": 5.5, "pct": 3.25}},
    "task_last_result": {"task_operator_result": 0, "task_camera_result": 267009},
    "disks": [{"predict_failure": False, "smart": {"smart_5_reallocated": 0}}],
}


class BrokerError(Exception):
    pass


class AuthError(BrokerError):
    pass


class FakePika:
    exceptions = SimpleNamespace(AMQPError=BrokerError, ProbableAuthenticationError=AuthError,
                                ProbableAccessDeniedError=AuthError)

    def __init__(self):
        self.publishes = []
        self.confirms = 0
        self.connections = 0
        self.failure = None

    def ConnectionParameters(self, *args, **kwargs):
        return (args, kwargs)

    def PlainCredentials(self, *args):
        return args

    def BasicProperties(self, **kwargs):
        return kwargs

    def BlockingConnection(self, params):
        self.connections += 1
        if self.failure == "refused":
            raise ConnectionRefusedError("synthetic refusal")
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def channel(self):
        return self

    def confirm_delivery(self):
        self.confirms += 1

    def basic_publish(self, **kwargs):
        self.publishes.append(kwargs)
        if self.failure == "lost":
            raise BrokerError("synthetic connection loss")


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.db = self.root / "health.sqlite"
        self.profile = c.profile(c.strict_json(
            (ROOT / "docs/health-agent/contracts/profile-v1.json").read_text(encoding="utf-8")))
        self.store = HealthStore(self.db, root=self.root, mode="test", agent=AGENT,
                                 point=POINT, device=DEVICE, pvz=PVZ, create=True)
        snapshot = c.normalize(dict(SNAPSHOT), observed=STAMP)
        self.assertEqual(self.store.record(snapshot, self.profile, NOW, 86_400_000), "recorded")
        row = self.row()
        self.message_id, self.payload = row["message_id"], row["payload"]
        self.fake = FakePika()

    def tearDown(self):
        self.tmp.cleanup()

    def row(self):
        with self.store._connect(read=True) as db:
            info = db.execute(
                "SELECT message_id,payload,state,error,attempts FROM outbox").fetchone()
            return dict(info) if info is not None else None

    def transport(self):
        return HealthAMQPTransport(host="127.0.0.1", port=15683, vhost="health-test",
            exchange="health.telemetry", routing_key="windows.health",
            user="health-sender", password="synthetic-secret", profile=self.profile,
            agent=AGENT, point=POINT, device=DEVICE, pika_module=self.fake)

    def sender(self, now=NOW):
        return Sender(self.store, self.transport(), lambda: now,
                      policy=Policy(limit=1), jitter=lambda: 0.0)

    def test_confirm_success_publishes_exact_wire_and_acks(self):
        outcome = self.sender().cycle()
        self.assertEqual(outcome["acked"], 1)
        self.assertEqual(self.fake.connections, 1)
        self.assertEqual(self.fake.confirms, 1)
        self.assertEqual(len(self.fake.publishes), 1)
        published = self.fake.publishes[0]
        self.assertEqual(published["body"], self.payload)
        self.assertEqual(published["properties"]["message_id"], self.message_id)
        self.assertEqual(published["properties"]["user_id"], "health-sender")
        self.assertEqual(published["properties"]["delivery_mode"], 2)
        self.assertTrue(published["mandatory"])
        # Stored canonical bytes round-trip unchanged; no mutation or remapping.
        self.assertEqual(c.canonical(c.strict_json(published["body"])), self.payload)
        self.assertEqual(self.row()["state"], "acked")

    def test_connection_refusal_leaves_pending(self):
        self.fake.failure = "refused"
        outcome = self.sender().cycle()
        self.assertEqual(outcome["pending"], 1)
        self.assertEqual(self.fake.publishes, [])
        row = self.row()
        self.assertEqual((row["message_id"], row["payload"], row["state"]),
                         (self.message_id, self.payload, "pending"))

    def test_connection_loss_leaves_pending(self):
        self.fake.failure = "lost"
        outcome = self.sender().cycle()
        self.assertEqual(outcome["pending"], 1)
        self.assertEqual(self.fake.publishes[0]["body"], self.payload)
        self.assertEqual(self.row()["state"], "pending")

    def test_retry_same_id_and_bytes_then_acked(self):
        self.fake.failure = "lost"
        self.assertEqual(self.sender().cycle()["pending"], 1)
        self.fake.failure = None
        outcome = self.sender(now=NOW + 60_000).cycle()
        self.assertEqual(outcome["acked"], 1)
        self.assertEqual(len(self.fake.publishes), 2)
        for attempt in self.fake.publishes:
            self.assertEqual(attempt["body"], self.payload)
            self.assertEqual(attempt["properties"]["message_id"], self.message_id)
        with self.store._connect(read=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM outbox").fetchone()[0], 1)
        self.assertEqual(self.row()["state"], "acked")

    def invalid_response(self, message):
        transport = self.transport()
        response = transport(b'{"messages":[' + c.canonical(message) + b"]}",
                             timeout_ms=10_000)
        self.assertEqual(response.status, 400)
        self.assertIsNone(transport.last_message_id)
        self.assertEqual(self.fake.connections, 0)
        self.assertEqual(self.fake.confirms, 0)
        self.assertEqual(self.fake.publishes, [])

    def test_invalid_observation_rejected_before_connect(self):
        foreign = c.strict_json(self.payload)
        foreign["deviceCode"] = "other-host"
        self.invalid_response(foreign)
        broken = c.strict_json(self.payload)
        broken["payload"]["uptimeHours"] = -1
        self.invalid_response(broken)

    def test_foreign_scope_adapter_rejects_valid_message(self):
        transport = HealthAMQPTransport(host="127.0.0.1", port=15683, vhost="health-test",
            exchange="health.telemetry", routing_key="windows.health",
            user="health-sender", password="synthetic-secret", profile=self.profile,
            agent=AGENT, point=POINT, device="other-host", pika_module=self.fake)
        response = transport(b'{"messages":[' + self.payload + b"]}", timeout_ms=10_000)
        self.assertEqual(response.status, 400)
        self.assertEqual(self.fake.connections, 0)

    def test_invalid_scope_or_profile_rejected_at_construction(self):
        for kwargs in ({"agent": ""}, {"point": "bad" + "!"}, {"device": None}):
            with self.subTest(kwargs=kwargs):
                params = dict(host="127.0.0.1", port=15683, vhost="health-test",
                    exchange="health.telemetry", routing_key="windows.health",
                    user="health-sender", password="synthetic-secret", profile=self.profile,
                    agent=AGENT, point=POINT, device=DEVICE)
                params.update(kwargs)
                with self.assertRaises(ValueError):
                    HealthAMQPTransport(pika_module=self.fake, **params)
        with self.assertRaises(ValueError):
            HealthAMQPTransport(host="127.0.0.1", port=15683, vhost="health-test",
                exchange="health.telemetry", routing_key="windows.health",
                user="health-sender", password="synthetic-secret",
                profile={"schemaVersion": 1, "fields": {}}, agent=AGENT,
                point=POINT, device=DEVICE, pika_module=self.fake)


if __name__ == "__main__":
    unittest.main()
