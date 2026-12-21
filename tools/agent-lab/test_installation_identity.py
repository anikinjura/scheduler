"""Authorization requires independent receiver grants and exact assignments."""
import tempfile
from pathlib import Path
import unittest

from receiver import Inbox, Receiver
from test_receiver import NOW, KEY, AUTH, doc, payload


class GrantTest(unittest.TestCase):
    def test_foreign_grant_never_replaces_assignment_or_current_permission(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=Inbox(Path(tmp)/"queue.db")
            r=Receiver(db,{KEY:"agent-a"},{"agent-a":("site-a",True)},[],
                       now=lambda:NOW)
            d=doc(pickupPointCode="site-b")
            def result():
                return r.handle(AUTH,payload(d))[1]["receipts"][0]
            self.assertEqual(result()["code"],"SITE_MISMATCH")
            r.grants=frozenset({("agent-a","site-b")})
            self.assertEqual(result()["code"],"ASSIGNMENT_MISSING")
            r.assignments=frozenset({("agent-a","site-b","cam-a","cameraRecordingFresh","local_archive")})
            self.assertEqual(result()["status"],"accepted")
            self.assertEqual(result()["status"],"duplicate")
            r.grants=frozenset()
            self.assertEqual(result()["code"],"SITE_MISMATCH")
            r.agents={"agent-a":("site-a",False)}
            self.assertEqual(r.handle(AUTH,payload(d))[0],403)
            self.assertEqual(len(db.rows()),1)
