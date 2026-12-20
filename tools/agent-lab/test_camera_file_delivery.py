"""Actual archive files -> S1/S2 -> lab SQLite -> loopback TLS camera inbox."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
from threading import Event, Thread
from unittest import TestCase, main
from unittest.mock import patch
from uuid import uuid4

from delivery import Sender
from camera_file_bridge import commit_scan
from https_transport import LoopbackTransport
from pipeline_store import Store
from receiver import Inbox, Receiver, serve
from scheduler_runner.tasks.cameras import structured_scan as scan
from scheduler_runner.tasks.cameras.camera_paths import unv_path_builder, xiaomi_path_builder

UTC = timezone.utc
T = datetime(2026, 12, 21, 0, 5, tzinfo=UTC)
UNV = scan.LocalCamera("unv_local", "synthetic-unv", "a")
MI = scan.LocalCamera("xiaomi_local", "synthetic-mi", "b")
DEVICES = {UNV.camera_id:"lab-unv", MI.camera_id:"lab-mi"}


class FileDelivery(TestCase):
    def test_file_states_timeout_and_durable_tls_retry(self):
        with tempfile.TemporaryDirectory() as working:
            root = Path(working).resolve()
            roots = {k:root/k for k in ("a","b")}
            for path in roots.values():
                path.mkdir()
            legacy = root / "legacy-camera.json"
            sentinel = b'{"camera":"legacy-canary"}\n'
            legacy.write_bytes(sentinel)
            cert, key = root/"cert.pem", root/"key.pem"
            subprocess.run(["openssl","req","-x509","-nodes","-newkey","rsa:2048","-days","1",
                            "-subj","/CN=127.0.0.1","-addext","subjectAltName=IP:127.0.0.1",
                            "-out",str(cert),"-keyout",str(key)], capture_output=True, check=True, timeout=15)
            token = uuid4().hex
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(cert,key)
            store = Store(root)
            now_ms = int(T.timestamp()*1000)
            written = []
            allowed_socket_connect = socket.socket.connect
            allowed_socket_bind = socket.socket.bind
            def connect(sock,address):
                self.assertEqual(address[0],"127.0.0.1")
                return allowed_socket_connect(sock,address)
            def bind(sock,address):
                self.assertEqual(address[0],"127.0.0.1")
                return allowed_socket_bind(sock,address)
            def denied(*_args,**_kwargs):
                raise AssertionError("legacy side effect attempted")
            def scan_at(when, **kwargs):
                return scan.scan_local_archive((UNV,MI), roots, clock=lambda:when, zone=UTC, **kwargs)
            def enter(batch):
                return commit_scan(store,batch,agent_code="lab-agent",point_code="lab-point",device_codes=DEVICES,
                                   validity_ms=300_000,refresh_ms=240_000)
            def fixture(path, observed):
                path.parent.mkdir(parents=True,exist_ok=True)
                path.touch()
                os.utime(path,(observed.timestamp(),observed.timestamp()))
                return path
            def sql(query):
                with store.connect() as db:
                    return [tuple(row) for row in db.execute(query)]
            @contextmanager
            def listener(*,drop=False):
                inbox = Inbox(root/"inbox.sqlite")
                class FaultReceiver(Receiver):
                    def handle(self, auth, data):
                        written.append(data)
                        status, result = super().handle(auth,data)
                        if drop:
                            return None, {}
                        return status, result
                receiver = FaultReceiver(inbox,{token:"lab-agent"},{"lab-agent":("lab-point",True)},
                            {("lab-agent","lab-point",device,"cameraRecordingFresh","local_archive")
                             for device in DEVICES.values()},now=lambda:now_ms)
                with serve(receiver,tls_context=ctx) as server:
                    worker = Thread(target=server.serve_forever,daemon=True)
                    worker.start()
                    try:
                        yield LoopbackTransport(f"https://127.0.0.1:{server.server_port}/ingest",token,str(cert)), inbox
                    finally:
                        server.shutdown()
                        worker.join(5)
            legacy_modules = {
                f"scheduler_runner.tasks.cameras.{x}": None
                for x in ("VideoMonitorScript","CloudMonitorScript","CopyScript","CleanupScript")
            }
            legacy_modules["scheduler_runner.utils.notifications"] = None
            check_root = scan._Walker.check_root
            def temporary_root(walker, path):
                self.assertIn(path,roots.values())
                self.assertTrue(path.is_relative_to(root))
                return check_root(walker,path)
            with patch.dict(sys.modules,legacy_modules),patch.object(scan._Walker,"check_root",temporary_root), \
                 patch.object(socket.socket,"connect",connect),patch.object(socket.socket,"bind",bind), \
                 patch.object(os,"system",denied),patch.object(subprocess,"Popen",denied):
                a = fixture(unv_path_builder(roots["a"],UNV.uid,T)/"segment",T)
                fixture(xiaomi_path_builder(roots["b"],MI.uid,T)/"segment",T)
                initial = scan_at(T)
                self.assertEqual([x.reason for x in initial.checks],["fresh","fresh"])
                self.assertEqual([r["status"] for r in enter(initial)],["queued","queued"])
                earlier = scan_at(T+timedelta(seconds=5))
                before = sql("SELECT message_id,payload_json FROM outbox ORDER BY message_id")
                with listener(drop=True) as (transport,inbox):
                    self.assertEqual(Sender(store,transport,lambda:now_ms,jitter=lambda:1).cycle()["pending"],2)
                    received = sorted((r["message_id"],r["canonical"],r["receipt_id"]) for r in inbox.rows())
                    self.assertEqual([(i,b) for i,b,_ in received],before)
                now_ms += 1_000
                store = Store(root)
                with listener() as (transport,inbox):
                    self.assertEqual(Sender(store,transport,lambda:now_ms,jitter=lambda:1).cycle()["acked"],2)
                    self.assertEqual(sql("SELECT message_id,receipt_id FROM outbox ORDER BY message_id"),
                                     [(i,r) for i,_,r in received])
                    self.assertEqual(len(inbox.rows()),2)
                self.assertEqual(written[0],written[1])

                later = T+timedelta(seconds=12)
                os.utime(a,((T-timedelta(hours=3)).timestamp(),)*2)
                self.assertEqual(enter(scan_at(later))[0]["message"]["reason"],"stale")
                a.unlink()
                later += timedelta(seconds=1)
                self.assertEqual(enter(scan_at(later))[0]["message"]["reason"],"missing")
                roots["a"].rename(root/"unavailable")
                later += timedelta(seconds=1)
                unknown = enter(scan_at(later))[0]["message"]
                self.assertEqual((unknown["deviceCode"],unknown["reason"],unknown["value"]),
                                 ("lab-unv","source_unavailable",None))
                (root/"unavailable").rename(roots["a"])
                later += timedelta(seconds=1)
                fixture(a,later)
                self.assertEqual(enter(scan_at(later))[0]["message"]["reason"],"fresh")

                projection = sql("SELECT * FROM technical_projection ORDER BY entity_key")
                self.assertEqual(enter(earlier)[0]["status"],"stale")
                self.assertEqual(sql("SELECT * FROM technical_projection ORDER BY entity_key"),projection)
                # The first camera completed; block the second deterministically.
                real, second_started, release, finished = scan._scan_one, Event(), Event(), Event()
                def stalled(camera,*args):
                    if camera == MI:
                        second_started.set()
                        release.wait(5)
                        finished.set()
                    return real(camera,*args)
                prior = sql("SELECT * FROM technical_projection ORDER BY entity_key")
                with patch.object(scan,"_scan_one",stalled):
                    try:
                        timeout = scan_at(later+timedelta(seconds=1),timeout_seconds=.25)
                        self.assertTrue(second_started.is_set())
                        self.assertEqual((timeout.checks,timeout.diagnostic.reason),((),"timeout"))
                        self.assertEqual(enter(timeout),[])
                    finally:
                        release.set()
                        finished.wait(2)
                self.assertEqual(sql("SELECT * FROM technical_projection ORDER BY entity_key"),prior)
                now_ms = int(later.timestamp()*1000)+1_000
                with listener() as (transport,inbox):
                    self.assertEqual(Sender(store,transport,lambda:now_ms).cycle()["acked"],4)
                    self.assertEqual(len(inbox.rows()),6)
                self.assertEqual(sql("SELECT state,count(*) FROM outbox GROUP BY state"),[("acked",6)])
            self.assertEqual(legacy.read_bytes(),sentinel)
            print(json.dumps({"scenario":"unv+xiaomi temporary file roots",
                              "durable_receipts":[dict(messageId=i,receiptId=r) for i,_,r in received],
                              "first_wire_envelopes":json.loads(written[0])["messages"],
                              "states":["fresh","stale","missing","unknown","recovery"],
                              "timeout":"discarded_partial_scan","acknowledged_rows":6,"duplicate_rows":0},
                             sort_keys=True))


if __name__ == "__main__":
    main()
