"""Issue #2: GET preparation and the durable POST boundary are distinct."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from compose_delivery import ComposeWorker
from compose_rest import ReadbackMismatch
from receiver import Inbox, delivery_key
from test_compose_profiles import LocalCompose
from test_receiver import NOW, doc


class PostBoundary(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.ticks = NOW
        self.path = Path(temp.name) / "inbox.sqlite"
        self.inbox = self.open_inbox()
        self.first = doc("first")
        self.second = doc("second", device="cam-b")
        self.inbox.insert("agent-a", self.first, NOW)
        self.inbox.insert("agent-a", self.second, NOW + 1)
        self.compose = LocalCompose(None)

    def open_inbox(self):
        return Inbox(self.path, now=lambda: self.ticks)

    def stages(self):
        return {r["message_id"]:r["stage"] for r in self.inbox.rows()}

    def assert_one_post_per_item(self):
        keys = [self.compose._values(row)["edgeDeliveryKey"] for row in self.compose.records.values()]
        self.assertCountEqual(keys, [delivery_key(self.first), delivery_key(self.second)])
        self.assertEqual(self.compose.posts, 2)

    def test_directory_timeout_before_post_survives_restart(self):
        # The delivery-key lookup succeeds (absent); only the prerequisite GET fails.
        original = self.compose._request
        def fail_tenant_get(method, path, *args, **kwargs):
            if method == "GET" and path.startswith("/tenant/"):
                raise TimeoutError("synthetic directory outage")
            return original(method,path,*args,**kwargs)
        with patch.object(self.compose,"_request",side_effect=fail_tenant_get):
            self.assertEqual(ComposeWorker(self.inbox,self.compose).tick(),"pending")
        self.assertEqual(self.compose.posts,0)
        self.assertEqual(self.stages()["first"],"pending")
        after_restart = ComposeWorker(self.open_inbox(), self.compose)
        self.ticks += 6000  # also tests fairness when the retry is already due
        self.assertEqual(after_restart.tick(),"confirmed")
        self.assertEqual(self.stages(),{"first":"pending","second":"confirmed"})
        self.assertEqual(after_restart.tick(),"confirmed")
        self.assertIsNone(after_restart.tick())
        self.assert_one_post_per_item()

    def test_prepared_request_cannot_be_sent_by_expired_owner(self):
        original = self.compose._request
        def finish_after_lease(method, path, *args, **kwargs):
            result = original(method,path,*args,**kwargs)
            if method == "GET" and path.startswith("/tenant/"):
                self.ticks += self.inbox.lease_ms
            return result
        with patch.object(self.compose,"_request",side_effect=finish_after_lease):
            self.assertIsNone(ComposeWorker(self.inbox,self.compose).tick())
        self.assertEqual(self.compose.posts,0)
        after_restart = ComposeWorker(self.open_inbox(), self.compose)
        self.assertEqual(after_restart.tick(),"confirmed")
        self.assertEqual(after_restart.tick(),"confirmed")
        self.assertEqual(self.stages(),{"first":"confirmed","second":"confirmed"})
        self.assert_one_post_per_item()

    def test_lost_reply_after_post_reconciles_without_resending(self):
        original = self.compose._request
        calls = []
        def check_boundary(method, path, *args, **kwargs):
            with self.inbox.transaction() as db:
                row = db.execute("SELECT post_started FROM inbox_post_attempt").fetchone()
            calls.append((method,None if row is None else row[0]))
            return original(method,path,*args,**kwargs)
        self.compose.raise_after_post = True
        with patch.object(self.compose,"_request",side_effect=check_boundary):
            self.assertEqual(ComposeWorker(self.inbox,self.compose).tick(),"uncertain")
        self.assertEqual(calls, [("GET",0),("POST",1)])
        self.assertEqual(self.compose.posts,1)
        self.compose.raise_after_post = False
        after_restart = ComposeWorker(self.open_inbox(),self.compose)
        self.assertEqual(len(after_restart.reconcile()),1)
        self.assertEqual(after_restart.tick(),"confirmed")
        self.assertIsNone(after_restart.tick())
        self.assert_one_post_per_item()

    def test_bad_directory_mapping_is_not_retried_or_sent(self):
        with patch.object(self.compose,"_resolve",side_effect=ReadbackMismatch("synthetic conflict")):
            self.assertEqual(ComposeWorker(self.inbox,self.compose).tick(),"uncertain")
        self.assertEqual(self.compose.posts,0)
        worker = ComposeWorker(self.open_inbox(),self.compose)
        self.assertEqual(worker.tick(),"confirmed")
        self.assertIsNone(worker.tick())
        self.assertEqual(worker.reconcile(),[])
        self.assertEqual(self.compose.posts,1)
        self.assertEqual(self.stages(),{"first":"uncertain","second":"confirmed"})


if __name__ == "__main__":
    unittest.main()
