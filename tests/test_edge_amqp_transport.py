"""Synthetic tests: Edge diagnostics adapter over the generic AMQP transport."""
import json
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from scheduler_runner.tasks.edge_capture import contract as c
from scheduler_runner.tasks.edge_capture.amqp_transport import (
    ROUTING_KEY, EdgeAMQPTransport, send_due)
from scheduler_runner.tasks.edge_capture.ingress import from_export, from_live
from scheduler_runner.tasks.edge_capture.test_ingress import FIX, SCOPE
from scheduler_runner.tasks.edge_capture import test_outgoing, test_store
from scheduler_runner.tasks.edge_capture.test_store import live_batch
from tests.test_health_amqp_transport import FakePika

PARTIAL = {"source": "orders", "coverage": "partial", "detected": 3, "saved": 1,
           "duplicates": 1, "rejected": 1, "failed": 0, "skipped": 0, "partial": 1}
ZERO = {"source": "orders", "coverage": "partial", "detected": 0, "saved": 0,
        "duplicates": 0, "rejected": 0, "failed": 0, "skipped": 0, "partial": 0}
UNKNOWN = {"source": "orders", "coverage": "unknown",
           **{key: None for key in c.METRICS}}


def batch_id(value):
    return f"00000000-0000-4000-8000-{value:012d}"


def observation_id(value):
    return f"{value:064x}"


def receipt(day, identifier, *, detected=0, saved=0, duplicates=0,
            rejected=0, failed=0, skipped=0, partial=0, attempts=0):
    return {
        "kind": "snapshot-batch", "at": f"{day}T18:15:00.000Z", "area": "выдача",
        "source": "orders", "batchId": batch_id(identifier),
        "detected": detected, "saved": saved, "duplicates": duplicates,
        "rejected": rejected, "failed": failed, "skipped": skipped,
        "partial": partial, "reasons": {}, "partialReasons": {},
        "attempts": attempts,
    }


def snapshot(day, identifier):
    return {
        "kind": "snapshot", "at": f"{day}T18:15:00.000Z", "area": "выдача",
        "source": "orders", "observationId": observation_id(identifier),
        "accounting": "unconfirmed", "issues": [], "completeness": "unknown",
        "page": "00000000-0000-4000-8000-000000000001",
        "tab": "00000000-0000-4000-8000-000000000002",
        "signal": "Наблюдение цены",
    }


def live(events, identifier):
    document = {"ingressVersion": 1, "batchId": batch_id(identifier), "events": events}
    return from_live(json.dumps(document).encode(), SCOPE)


class EdgeAMQPTests(unittest.TestCase):
    seed = test_store.EdgeSQLiteTests.seed
    sql = test_store.EdgeSQLiteTests.sql
    cli = test_store.EdgeSQLiteTests.cli
    init = test_outgoing.OutgoingTests.init

    def setUp(self):
        test_store.EdgeSQLiteTests.setUp(self)
        self.profile = c.load_profile(FIX / "profile-v1.json")
        self.fake = FakePika()

    def transport(self, *, wire_profile=None, **changes):
        return EdgeAMQPTransport(
            host="127.0.0.1", port=15683, vhost="edge-test",
            exchange="edge.telemetry", user="edge-sender",
            password="synthetic-secret",
            profile=self.profile if wire_profile is None else wire_profile,
            scope=replace(SCOPE, **changes),
            pika_module=self.fake)

    def outbox(self):
        return self.sql("SELECT message_id,payload,state,revision FROM outbox ORDER BY revision")

    def test_strict_v1_profile_scope_and_fixed_route(self):
        self.assertEqual(self.transport().broker.routing_key, "edge.capture.daily")
        nested = c.Profile(1, (("nested", "source"), *self.profile.paths[1:]))
        for profile in (c.load_profile(FIX / "profile-v17.json"), nested,
                        replace(self.profile, version=2)):
            with self.subTest(profile=profile.version), self.assertRaises(ValueError):
                self.transport(wire_profile=profile)
        for kwargs in ({"agent": ""}, {"point": "bad!"}, {"point": None}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.transport(**kwargs)

    def test_invalid_scope_and_contract_rejected_before_connect(self):
        totals = {key: 0 for key in c.METRICS}
        message = c.build(SCOPE, "orders", "2026-12-20", totals, 1, str(uuid4()),
                          self.profile)
        body = b'{"messages":[' + c.canonical(message) + b"]}"
        foreign = self.transport(point="other-point")
        response = foreign(body, timeout_ms=10_000)
        self.assertEqual((response.status, foreign.last_message_id), (400, None))
        broken = dict(message, payload=dict(message["payload"], detected=1))
        response = self.transport()(b'{"messages":[' + c.canonical(broken) + b"]}",
                                    timeout_ms=10_000)
        self.assertEqual(response.status, 400)
        self.assertEqual(self.fake.connections, 0)
        self.assertEqual(self.fake.confirms, 0)
        self.assertEqual(self.fake.publishes, [])

    def test_partial_unknown_zero_use_flat_v1_payload(self):
        db = self.init()
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        db.commit(live_batch())
        db.commit(live([receipt("2026-12-21", 41)], 41))
        db.commit(live([snapshot("2026-12-22", 51)], 51))
        messages = [
            db.build(day, "orders", self.profile, now=now, preview=True)["message"]
            for day in ("2026-12-20", "2026-12-21", "2026-12-22")
        ]
        self.assertEqual([message["payload"] for message in messages],
                         [PARTIAL, ZERO, UNKNOWN])
        for message in messages:
            self.assertEqual(message["schemaVersion"], 1)
            c.validate(message, {1: self.profile})
            self.assertEqual(c.wire_bytes(message, {1: self.profile}),
                             c.canonical(message))

    def test_confirm_success_publishes_exact_store_bytes(self):
        db = self.init()
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        db.commit(live_batch())
        self.assertEqual(db.build("2026-12-20", "orders", self.profile, now=now)["status"],
                         "queued")
        [(message_id, payload, state, _)] = self.outbox()
        outcome = send_due(db, self.transport(), now=now)
        self.assertEqual(outcome["acked"], 1)
        self.assertEqual(self.fake.connections, 1)
        self.assertEqual(self.fake.confirms, 1)
        published = self.fake.publishes[0]
        self.assertEqual(published["body"], payload)
        self.assertEqual(published["routing_key"], ROUTING_KEY)
        self.assertEqual(published["exchange"], "edge.telemetry")
        self.assertTrue(published["mandatory"])
        self.assertEqual(published["properties"]["message_id"], message_id)
        self.assertEqual(published["properties"]["user_id"], "edge-sender")
        self.assertEqual(published["properties"]["delivery_mode"], 2)
        self.assertEqual(self.outbox()[0][2], "acked")

    def test_lost_confirm_retries_identical_bytes_and_id(self):
        db = self.init()
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        db.commit(live_batch())
        self.fake.failure = "lost"
        self.assertEqual(send_due(db, self.transport(), now=now)["pending"], 1)
        [(message_id, payload, state, _)] = self.outbox()
        self.assertEqual(state, "pending")
        self.assertEqual(self.fake.publishes[0]["body"], payload)
        self.fake.failure = None
        outcome = send_due(db, self.transport(), now=now + timedelta(seconds=60))
        self.assertEqual(outcome["acked"], 1)
        self.assertEqual(len(self.fake.publishes), 2)
        for attempt in self.fake.publishes:
            self.assertEqual(attempt["body"], payload)
            self.assertEqual(attempt["properties"]["message_id"], message_id)
        self.assertEqual(self.outbox(), [(message_id, payload, "acked", 1)])

    def test_evening_shutdown_and_moscow_cutoff(self):
        db = self.init()
        db.commit(live_batch())
        evening = datetime(2026, 12, 20, 19, tzinfo=timezone.utc)
        for minutes in (0, 124):
            self.assertEqual(send_due(db, self.transport(), now=evening + timedelta(minutes=minutes))["claimed"], 0)
        self.assertEqual(self.outbox(), [])
        self.assertEqual(send_due(db, self.transport(), now=evening + timedelta(minutes=125))["acked"], 1)

    def test_catch_up_after_evening_shutdown_sends_each_day(self):
        db = self.init()
        db.commit(live_batch())
        db.commit(live([receipt("2026-12-21", 41)], 41))
        db.commit(live([snapshot("2026-12-22", 51)], 51))
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        results = db.build_due(self.profile, now=now)
        self.assertEqual([item["status"] for item in results].count("queued"), 3)
        self.assertEqual([item["status"] for item in results].count("no_evidence"), 3)
        acked = 0
        for offset in range(5):
            outcome = send_due(db, self.transport(), now=now + timedelta(seconds=offset))
            if not outcome["claimed"]:
                break
            acked += outcome.get("acked", 0)
        self.assertEqual(acked, 3)
        rows = self.outbox()
        self.assertEqual({row[2] for row in rows}, {"acked"})
        self.assertEqual(len(rows), 3)
        self.assertEqual({item["body"] for item in self.fake.publishes},
                         {row[1] for row in rows})
        self.assertEqual({item["properties"]["message_id"] for item in self.fake.publishes},
                         {row[0] for row in rows})
        self.assertEqual({item["routing_key"] for item in self.fake.publishes},
                         {ROUTING_KEY})

    def test_no_evidence_writes_and_sends_nothing(self):
        db = self.init()
        outcome = send_due(db, self.transport(), now=datetime(2026, 12, 23, 12, tzinfo=timezone.utc))
        self.assertEqual(outcome["claimed"], 0)
        self.assertEqual(self.outbox(), [])
        self.assertEqual(self.fake.connections, 0)
        self.assertEqual(self.fake.publishes, [])

    def test_archive_apply_is_not_live(self):
        db = self.init()
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        batch = from_export((FIX / "v11-daily.json").read_bytes(), SCOPE)
        self.assertEqual(db.apply_file(batch)["status"], "imported")
        self.assertEqual(db.build("2026-12-20", "orders", self.profile, now=now)["status"],
                         "no_evidence")
        self.assertEqual(send_due(db, self.transport(), now=now)["claimed"], 0)
        self.assertEqual(self.outbox(), [])
        self.assertEqual(self.fake.connections, 0)

    def test_helper_checks_scope_before_writes(self):
        db = self.init()
        db.commit(live_batch())
        for field in ("agent", "point", "profile"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "out_of_scope_edge_store"):
                send_due(db, self.transport(**{field: "other"}),
                         now=datetime(2026, 12, 23, 12, tzinfo=timezone.utc))
        self.assertEqual(self.outbox(), [])
        self.assertEqual(self.fake.connections, 0)

    def test_late_changed_revision_then_unchanged_repeat(self):
        db = self.init()
        now = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        db.commit(live_batch())
        first = db.build("2026-12-20", "orders", self.profile, now=now)
        self.assertEqual((first["status"], first["revision"]), ("queued", 1))
        [(_, first_payload, _, _)] = self.outbox()
        db.commit(live([receipt("2026-12-20", 31, detected=2, saved=2)], 31))
        second = db.build("2026-12-20", "orders", self.profile, now=now)
        self.assertEqual((second["status"], second["revision"]), ("queued", 2))
        rows = self.outbox()
        self.assertEqual([row[3] for row in rows], [1, 2])
        self.assertNotEqual(rows[0][1], rows[1][1])
        self.assertEqual(rows[0][1], first_payload)
        repeat = db.build("2026-12-20", "orders", self.profile, now=now)
        self.assertEqual((repeat["status"], repeat["revision"]), ("unchanged", 2))
        self.assertEqual(self.outbox(), rows)


if __name__ == "__main__":
    unittest.main()
