"""Iteration tests using the real SQLite operation and common Sender entrypoint."""
from pathlib import Path
import tempfile
from threading import Barrier, Thread
import unittest

from scheduler_runner.tasks.operations import cloud
from scheduler_runner.tasks.operations.store import OperationsStore
from scheduler_runner.utils.delivery.sender import Response, Sender

PROFILE={"stream":"cloud_archive_status","schemaVersion":1,"fields":{"listable":"listable"}}


class PauseTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name).resolve()
        self.path=self.root/"operations.sqlite"
        self.now=2000

    def store(self, device="dev"):
        return OperationsStore(self.path,root=self.root,stream=cloud.CLOUD,mode="test",pvz="TRAINING",
            agent="agent",point="point",device=device,create=not self.path.exists())

    def seed(self, store):
        store.record({"listable":True},"accessible","1970-01-01T00:00:02.000Z",
                     PROFILE,now_ms=2000,heartbeat_ms=1000)

    def send(self, response, device="dev"):
        return Sender(self.store(device),lambda *_args, **_kw: response,lambda:self.now,jitter=lambda:0).cycle()

    def test_restart_auth_and_scope(self):
        for device in ("dev","other"):
            self.seed(self.store(device))
        self.assertEqual(self.send(Response(401))["pending"],1)
        self.now=4000
        self.assertTrue(self.send(Response(200))["paused"])
        self.assertEqual(self.send(Response(500),"other")["claimed"],1)
        self.now=302000
        self.assertEqual(self.send(Response(500))["claimed"],1)

    def test_rate_limit_restart_without_other_ready_rows_leaking(self):
        store=self.store()
        self.seed(store)
        self.assertEqual(self.send(Response(429,retry_after="9"))["pending"],1)
        store.record({"listable":False},"missing","1970-01-01T00:00:03.000Z",
                     PROFILE,now_ms=3000,heartbeat_ms=1000)
        self.now=10999
        self.assertEqual(self.send(Response(500)),{"paused":True,"claimed":0})
        self.now=11000
        self.assertEqual(self.send(Response(500))["claimed"],2)

    def test_parallel_deadlines_monotone(self):
        self.seed(self.store())
        barrier=Barrier(2)
        errors=[]
        def update(deadline):
            try:
                barrier.wait(timeout=2)
                self.store().defer_delivery(deadline)
            except Exception as exc:
                errors.append(exc)
        threads=[Thread(target=update,args=(deadline,)) for deadline in (8000,4000)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=3)
        self.assertEqual(errors,[])
        self.now=7999
        self.assertTrue(self.send(Response(500))["paused"])
        self.now=8000
        self.assertEqual(self.send(Response(500))["claimed"],1)

    def test_hold_commits_before_item_settlement(self):
        from unittest.mock import patch
        self.seed(self.store())
        with patch.object(OperationsStore,"settle",side_effect=RuntimeError("simulated interruption")):
            with self.assertRaises(RuntimeError):
                self.send(Response(429,retry_after="90"))
        self.now=39000  # elapsed beyond the item lease, but before route pause.
        self.assertEqual(self.send(Response(500)),{"paused":True,"claimed":0})

    def test_inflight_ack_does_not_clear_newer_hold(self):
        store=self.store()
        self.seed(store)
        item=store.claim(2000,1,30000)[0]
        self.store().defer_delivery(9000)
        self.assertTrue(store.settle(item["message_id"],item["lease_token"],"acked",3000,receipt_id="valid"))
        self.now=4000
        self.assertEqual(self.send(Response(500)),{"paused":True,"claimed":0})
