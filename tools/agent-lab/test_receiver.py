import concurrent.futures
import json
from pathlib import Path
import sqlite3
import ssl
import subprocess
import tempfile
import threading
import unittest
import urllib.request
from unittest.mock import patch

from compose_delivery import ComposeWorker
from compose_fixture import MockCompose
from compose_rest import ComposeREST
from https_transport import LoopbackTransport
from pipeline_contract import canonical, key_of, stamp
from receiver import Inbox, Receiver, delivery_key, serve, MAX_BODY

NOW=1_800_000_000_000
KEY="synthetic-local-bearer-0001"
OTHER="synthetic-local-bearer-0002"
AUTH="Bearer "+KEY

def doc(mid="m1",device="cam-a",source="local_archive",age=0,revision=1,value=True,**kw):
    d=dict(schemaVersion=1,messageId=mid,stream="technical_state",agentCode="agent-a",pickupPointCode="site-a",
           deviceCode=device,metricCode="cameraRecordingFresh",source=source,value=value,
           quality="unknown" if value is None else "good",
           reason="source_unavailable" if value is None else ("fresh" if value else "stale"),
           observedAt=stamp(NOW-age),validUntil=stamp(NOW-age+300000),revision=revision)
    d.update(kw);d["entityKey"]=key_of(d);return d

def payload(*docs):
    return canonical({"messages":list(docs)}).encode()

class ReceiverCase(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db=Inbox(Path(self.temp.name)/"queue.db")
        self.r=Receiver(self.db,{KEY:"agent-a",OTHER:"agent-off"},
                        {"agent-a":("site-a",True),"agent-off":("site-b",False)},
                        [( "agent-a","site-a",device,"cameraRecordingFresh",source)
                          for device in ("cam-a","cam-b") for source in ("local_archive","cloud_archive")],now=lambda:NOW)
        self.compose=MockCompose()
        self.w=ComposeWorker(self.db,self.compose)

    def recv(self,*docs,auth=AUTH):
        return self.r.handle(auth,payload(*docs))

    def test_initialization_releases_database_handle(self):
        connect = sqlite3.connect
        connections = []

        def track(*args, **kwargs):
            connection = connect(*args, **kwargs)
            connections.append(connection)
            return connection

        path = self.db.path.with_name("init-only.db")
        try:
            with patch("receiver.sqlite3.connect", side_effect=track):
                Inbox(path)
            self.assertEqual(len(connections), 1)
            with self.assertRaises(sqlite3.ProgrammingError):
                connections[0].execute("SELECT 1")
            # This also exercises real deletion on platforms with exclusive file handles.
            path.unlink()
        finally:
            for connection in connections:
                connection.close()

    def test_partial_durable_restart_duplicate_conflict(self):
        d=doc()
        status,res=self.recv(d,doc("x",pickupPointCode="wrong"))
        self.assertEqual(status,200)
        a,b=res["receipts"];self.assertEqual((a["status"],b["code"]),("accepted","SITE_MISMATCH"))
        self.r.inbox=Inbox(self.db.path)
        self.assertEqual(self.recv(d)[1]["receipts"][0],dict(messageId="m1",status="duplicate",receiptId=a["receiptId"]))
        dup=self.recv(doc(value=False))[1]["receipts"][0]
        self.assertEqual(dup["status"],"conflict");self.assertEqual(len(self.db.rows()),1)

    def test_durable_receipt_does_not_expire_with_observation(self):
        original = doc()
        first = self.recv(original)[1]["receipts"][0]
        self.r.inbox = Inbox(self.db.path)
        self.r.now = lambda: NOW + 49 * 3600000
        repeat, historical = self.recv(original, doc("new-id"))[1]["receipts"]
        conflict, = self.recv(doc(value=False))[1]["receipts"]
        self.assertEqual(repeat, dict(messageId="m1", status="duplicate", receiptId=first["receiptId"]))
        self.assertEqual(historical["code"], "OBSERVATION_TIME")
        self.assertEqual(conflict["code"], "ID_PAYLOAD_CONFLICT")
        def retired(_):
            raise ValueError("unsupported_schema")
        self.r.decode = retired
        self.assertEqual(self.recv(original)[1]["receipts"][0], repeat)
        self.assertEqual(self.recv(doc("new-id"))[1]["receipts"][0]["code"], "unsupported_schema")
        self.r.decode = None
        self.r.assignments = frozenset()
        self.assertEqual(self.recv(original)[1]["receipts"][0]["code"], "ASSIGNMENT_MISSING")
        self.assertEqual(self.recv(original, auth="Bearer "+OTHER)[0],403)
        self.assertEqual(len(self.db.rows()),1)

    def test_concurrent_replay(self):
        with concurrent.futures.ThreadPoolExecutor(4) as t:
            results=list(t.map(lambda _:self.recv(doc())[1]["receipts"][0],range(12)))
        self.assertEqual(sum(r["status"]=="accepted" for r in results),1)
        self.assertEqual(len({r["receiptId"] for r in results}),1)

    def test_scope_and_nonconforming(self):
        u=doc("bad-ver",schemaVersion=2)
        r=self.recv(doc("other-agent",agentCode="different"),doc("other-device",device="missing"),
                    doc("old",age=3*86400000),u,doc("wrong-metric",metricCode="cameraAvailable"))[1]["receipts"]
        self.assertEqual([x["code"] for x in r],["AGENT_MISMATCH","ASSIGNMENT_MISSING","OBSERVATION_TIME","INVALID_CONTRACT","INVALID_CONTRACT"])
        off=doc("inactive",agentCode="agent-off",pickupPointCode="site-b")
        self.assertEqual(self.recv(off,auth="Bearer "+OTHER),(403,{"code":"AGENT_INACTIVE"}))
        self.assertEqual(self.recv(doc(),auth="Bearer pretend")[0],401)
        self.assertFalse(self.db.rows())

    def test_limits_and_duplicate_keys(self):
        self.assertEqual(self.r.handle(AUTH,b"x"*(MAX_BODY+1))[0],413)
        self.assertEqual(self.recv(doc(),doc())[0],400)
        self.assertEqual(self.r.handle(AUTH,b'{"messages":[],"messages":[]}')[0],400)

    def test_offline_and_crash_recovery(self):
        ticks = [NOW]
        self.db.now = lambda: ticks[0]
        accepted=self.recv(doc())[1]["receipts"][0]["receiptId"]
        self.compose.fail="offline"
        self.assertEqual(self.w.tick(),"pending");self.assertEqual(self.compose.posts,0)
        self.compose.fail=None
        self.assertIsNone(self.db.claim())
        ticks[0] += 5_000
        row=self.db.claim()
        self.assertEqual(row["receipt_id"],accepted)
        # Another process cannot acquire the durable outstanding claim.
        other=Inbox(self.db.path, now=lambda: ticks[0])
        self.assertIsNone(other.claim())
        self.assertEqual(other.stop_recover(),1)
        self.assertEqual(ComposeWorker(other,self.compose).reconcile(),[])
        self.assertEqual(other.rows()[0]["stage"],"uncertain")
        self.assertEqual(self.compose.posts,0)

    def test_expired_lookup_claim_can_repeat_and_fences_old_worker(self):
        ticks = [NOW]
        inbox = Inbox(self.db.path, now=lambda: ticks[0], lease_ms=1000)
        receipt, = self.recv(doc())[1]["receipts"]
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            candidates = list(pool.map(lambda _: inbox.claim(), range(8)))
        old, = [row for row in candidates if row is not None]
        ticks[0] += 1000
        restart = Inbox(self.db.path, now=lambda: ticks[0], lease_ms=1000)
        self.assertFalse(inbox.begin_post(receipt["receiptId"], old["attempt_token"]))
        new = restart.claim()
        self.assertEqual(new["receipt_id"], old["receipt_id"])
        self.assertNotEqual(new["attempt_token"], old["attempt_token"])
        self.assertFalse(inbox.advance(old["receipt_id"], "posting", "pending",
                                        attempt_token=old["attempt_token"]))
        ticks[0] += 1000
        self.assertEqual(ComposeWorker(restart, self.compose).tick(), "confirmed")
        self.assertEqual(self.compose.posts, 1)

    def test_crash_after_begin_leaves_uncertain_without_blocking_others(self):
        ticks = [NOW]
        inbox = Inbox(self.db.path, now=lambda: ticks[0], lease_ms=1000)
        d = doc("first")
        receipt, = self.recv(d)[1]["receipts"]
        abandoned = inbox.claim()
        self.assertTrue(inbox.begin_post(receipt["receiptId"], abandoned["attempt_token"]))
        self.assertFalse(inbox.begin_post(receipt["receiptId"], abandoned["attempt_token"]))
        self.recv(doc("other", device="cam-b"))
        ticks[0] += 1000
        restart = Inbox(self.db.path, now=lambda: ticks[0], lease_ms=1000)
        worker = ComposeWorker(restart, self.compose)
        self.assertEqual(worker.tick(),"confirmed")
        self.assertEqual(worker.reconcile(), [])
        stages = {row["message_id"]:row["stage"] for row in restart.rows()}
        self.assertEqual(stages, {"first":"uncertain", "other":"confirmed"})
        self.assertEqual(self.compose.posts,1)
        # Represents a previously executed POST whose result becomes visible late.
        self.compose.create(delivery_key(d), d, NOW)
        self.assertEqual(worker.reconcile(),[receipt["receiptId"]])
        self.assertEqual(worker.reconcile(),[])
        self.assertEqual(self.compose.posts,2)

    def test_legacy_posting_is_not_replayed(self):
        self.recv(doc("legacy"), doc("unrelated", device="cam-b"))
        with self.db.transaction() as db:
            db.execute("UPDATE inbox SET stage='posting' WHERE message_id='legacy'")
            db.execute("DROP TABLE inbox_post_attempt")
        restart = Inbox(self.db.path)
        self.assertEqual(ComposeWorker(restart,self.compose).tick(),"confirmed")
        self.assertEqual({row["message_id"]:row["stage"] for row in restart.rows()},
                         {"legacy":"uncertain","unrelated":"confirmed"})
        self.assertEqual(self.compose.posts,1)

    def test_uncertain_before_and_after_without_repost(self):
        a,b=self.recv(doc("before"),doc("after",revision=2))[1]["receipts"]
        # The worker may sort by receipt ID when times are equal; only outcome
        # and post count matter, not which message this synthetic failure hit.
        self.compose.fail="before"
        self.assertEqual(self.w.tick(),"uncertain")
        self.assertEqual(self.w.reconcile(),[])
        self.compose.fail="after"
        self.assertEqual(self.w.tick(),"uncertain")
        self.compose.fail=None
        confirmed,=self.w.reconcile()
        self.assertTrue(self.w.verify(confirmed,self.compose.observed))
        self.assertIsNone(self.w.tick())
        self.assertEqual(self.compose.posts,2)
        self.assertEqual(sorted(r["stage"] for r in self.db.rows()),["uncertain","verified"])

    def test_projection_is_separate_and_ttl(self):
        down=doc("down",value=False,age=2000,revision=2)
        replay=doc("old",age=3000,revision=1)
        equal=doc("equal",age=2000,revision=3)
        unknown=doc("unknown",value=None,revision=4)
        other=doc("other",device="cam-b")
        cloud=doc("cloud",source="cloud_archive")
        expired=doc("expired",device="cam-b",age=500000,revision=30)
        conflicting_revision=doc("old-rev",age=1000,revision=1)
        self.compose.camera_available["cam-a"]="working"
        for candidate in (down,replay,equal,conflicting_revision,unknown,other,cloud,expired):
            receipt=self.recv(candidate)[1]["receipts"][0]
            self.assertEqual(self.w.tick(),"confirmed")
            self.assertTrue(self.w.verify(receipt["receiptId"],self.compose.observed))
        self.assertEqual([self.compose.sessions[delivery_key(d)][2] for d in (down,replay,equal,conflicting_revision,unknown,other,cloud,expired)],["applied","old_or_equal","equal_time_conflict","old_or_equal","applied","applied","applied","expired"])
        self.assertEqual(self.compose.state(self.compose.subject(unknown),NOW),("unknown",None))
        self.assertEqual(self.compose.last_reliable(self.compose.subject(unknown),NOW),("good",False))
        self.assertEqual(self.compose.last_reliable(self.compose.subject(unknown),NOW+300000),("unknown",None))
        self.assertEqual(self.compose.state(self.compose.subject(other),NOW),("good",True))
        self.assertEqual(self.compose.state(self.compose.subject(other),NOW+300000),("unknown",None))
        self.assertEqual(self.compose.state(self.compose.subject(cloud),NOW),("good",True))
        self.assertEqual(self.compose.camera_available,{"cam-a":"working"})

    def test_https_commit_then_ack(self):
        root=Path(self.temp.name)
        cert,key=root/"cert.pem",root/"key.pem"
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1",
                        "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                        "-out",str(cert),"-keyout",str(key)],check=True,capture_output=True)
        server_ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_ctx.load_cert_chain(cert,key)
        with serve(self.r,tls_context=server_ctx) as srv:
            worker=threading.Thread(target=srv.serve_forever)
            worker.start()
            try:
                transport=LoopbackTransport(f"https://127.0.0.1:{srv.server_port}/ingest",KEY,str(cert))
                reply=transport(payload(doc()),timeout_ms=4000)
                self.assertEqual(reply.status,200)
                answer=json.loads(reply.body)["receipts"][0]
                self.assertEqual(answer["status"],"accepted")
                self.assertEqual(Inbox(self.db.path).rows()[0]["receipt_id"],answer["receiptId"])
            finally:
                srv.shutdown();worker.join()

    def test_preflight_refuses_nonlab_before_network(self):
        for origin,slug in [("https://example.test:443","pvz-dot-lab-a"),("http://127.0.0.1:1234","pvz02-owner-copy"),("http://127.0.0.1:1234/redirect","pvz-dot-lab-a")]:
            with self.assertRaisesRegex(ValueError,"refusing"):
                ComposeREST(origin,slug,KEY,{})
        with self.assertRaisesRegex(ValueError,"loopback"):
            LoopbackTransport("https://example.test:443/ingest",KEY,"unused")

if __name__=="__main__":
    unittest.main()
