"""Regression tests for Issue #2 using a local inbox and injected reads."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from compose_delivery import ComposeWorker
from compose_fixture import MockCompose
from compose_rest import ReadbackMismatch
from receiver import Inbox, delivery_key
from test_compose_profiles import LocalCompose
from test_receiver import NOW, doc


class SyntheticReads(MockCompose):
    def __init__(self, blocked, failure):
        super().__init__()
        self.blocked = blocked
        self.failure = failure

    def lookup(self, key):
        if key == self.blocked and self.failure is not None:
            raise self.failure
        return super().lookup(key)


class QueueReadIsolation(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "inbox.sqlite"
        self.ticks = NOW
        self.db = self.open_inbox()
        self.first = doc("first")
        self.second = doc("second", device="cam-b")
        self.db.insert("agent-a", self.first, NOW)
        self.db.insert("agent-a", self.second, NOW + 1)

    def open_inbox(self):
        return Inbox(self.path, now=lambda: self.ticks)

    def stages(self):
        return {row["message_id"]: (row["stage"], row["note"]) for row in self.db.rows()}

    def test_conflicting_readback_is_isolated_and_never_reposted(self):
        compose = SyntheticReads(delivery_key(self.first), ReadbackMismatch("ambiguous read"))
        work = ComposeWorker(self.db, compose)
        self.assertEqual(work.tick(), "uncertain")
        self.assertEqual(work.tick(), "confirmed")
        self.assertIsNone(work.tick())
        self.assertEqual(work.reconcile(), [])
        self.assertEqual(self.stages(), {
            "first": ("uncertain", "READBACK_MISMATCH"), "second": ("confirmed", None),
        })
        self.assertEqual(compose.posts, 1)
        self.assertNotIn(delivery_key(self.first), compose.rows)

    def test_ambiguous_directory_key_does_not_block_independent_fact(self):
        compose = LocalCompose(None)
        compose.create(delivery_key(self.first), self.first, NOW)
        other = deepcopy(compose.records["801"])
        other["recordID"] = "899"
        compose.records["899"] = other

        work = ComposeWorker(self.db, compose)
        self.assertEqual(work.tick(), "uncertain")
        self.assertEqual(work.tick(), "confirmed")
        self.assertEqual(work.reconcile(), [])
        self.assertEqual(compose.posts, 2)  # initial fixture + second fact only
        self.assertEqual(self.stages()["first"], ("uncertain", "READBACK_MISMATCH"))

    def test_transient_read_retry_survives_restart_and_unblocks_next_item(self):
        compose = SyntheticReads(delivery_key(self.first), TimeoutError())
        self.assertEqual(ComposeWorker(self.db, compose, lookup_retry_ms=1000).tick(), "pending")
        delayed = ComposeWorker(self.open_inbox(), compose, lookup_retry_ms=1000)
        self.assertEqual(delayed.tick(), "confirmed")
        self.assertEqual(self.stages()["first"], ("pending", "READ_UNAVAILABLE"))
        compose.failure = None
        self.ticks += 999
        self.assertIsNone(delayed.tick())
        self.ticks += 1
        self.assertEqual(delayed.tick(), "confirmed")
        self.assertEqual(compose.posts, 2)

    def test_slow_worker_still_prioritizes_previously_ready_facts(self):
        compose = SyntheticReads(delivery_key(self.first), TimeoutError())
        self.assertEqual(ComposeWorker(self.db, compose, lookup_retry_ms=1000).tick(), "pending")
        self.ticks += 10_000
        # The delay has expired, but second was ready before that retry deadline.
        self.assertEqual(ComposeWorker(self.open_inbox(), compose).tick(), "confirmed")
        self.assertEqual(self.stages()["second"], ("confirmed", None))
        self.assertEqual(compose.posts, 1)

    def test_stale_attempt_cannot_change_deadline_or_defer_after_begin_post(self):
        old = self.db.claim()
        self.ticks += self.db.lease_ms
        current = self.open_inbox().claim()
        receipt = current["receipt_id"]
        self.assertEqual(receipt, old["receipt_id"])
        self.assertFalse(self.db.defer_lookup(receipt, old["attempt_token"], 5000))
        token = current["attempt_token"]
        self.assertTrue(self.db.begin_post(receipt, token))
        self.assertFalse(self.db.defer_lookup(receipt, token, 5000))
        self.assertEqual(self.stages()["first"][0], "posting")


if __name__ == "__main__":
    unittest.main()
