"""Synthetic Edge v4 over real TLS, through the user CLI."""
from contextlib import contextmanager, closing
from dataclasses import replace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import queue
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from uuid import uuid4

import delivery
from scheduler_runner.tasks.cameras.camera_contract import CameraFact,V1
from scheduler_runner.tasks.cameras.camera_sqlite_store import CameraStore
from scheduler_runner.tasks.edge_capture.contract import load_profile
from scheduler_runner.tasks.edge_capture.ingress import Scope, canonical, from_live
from scheduler_runner.tasks.edge_capture.store import EdgeStore,migrate
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore,migrate_camera_schema
from scheduler_runner.tasks.reports.tests import test_kpi_sqlite_store as kpi

REPO=Path(__file__).resolve().parents[2]
FIX=REPO/"docs/edge-sqlite/fixtures"
SCOPE=Scope("edge-lab","pvz-lab","test-profile")


@contextmanager
def receiver(root,cert,key,token,fault=None):
    cmd=[sys.executable,str(REPO/"tools/agent-lab/edge_receiver.py"),"--mode","test",
         "--state-root",str(root),"--inbox",str(root/"receiver.sqlite"),"--agent",SCOPE.agent,"--point",SCOPE.point,
         "--token-file",str(token),"--cert",str(cert),"--key",str(key),
         "--profile",str(FIX/"profile-v1.json"),"--profile",str(FIX/"profile-v17.json")]
    if fault:
        cmd+=["--fault",fault]
    proc=subprocess.Popen(cmd,cwd=REPO,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    ready=queue.Queue()
    threading.Thread(target=lambda:ready.put(proc.stdout.readline()),daemon=True).start()
    try:
        yield json.loads(ready.get(timeout=10))["url"]
    finally:
        proc.terminate(); proc.communicate(timeout=10)


def rows(path,sql):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


class EdgeDeliveryTests(unittest.TestCase):
    def test_cli_mixed_maps_retry_and_route_isolation(self):
        with tempfile.TemporaryDirectory() as working:
            root=Path(working).resolve()
            self.round_trip(root)

    def push_live(self,root,config,path,doc):
        EdgeStore(path,scope=SCOPE,**config).commit(from_live(canonical(doc),SCOPE))

    def round_trip(self,root):
        path=root/"agent.sqlite"
        config=dict(state_root=root,mode="test")
        writer=KPIStore(path,agent_code=SCOPE.agent,profile=kpi.load_profile(kpi.V1),**config)
        writer.record(kpi.BASE)
        migrate_camera_schema(writer,root/"v1.sqlite")
        camera=CameraStore(path,agent_code=SCOPE.agent,profile=V1,refresh_ms=1000,**config)
        camera.record(CameraFact(SCOPE.agent,SCOPE.point,"cam1","local_archive",True,"good","fresh",
                      "2026-12-19T08:01:00.000Z","2026-12-19T08:02:00.000Z"),now_ms=time.time_ns()//1_000_000)
        migrate(writer,SCOPE,root/"v2.sqlite")
        old=rows(path,"SELECT message_id,payload,state,lease_token,receipt_id,attempts FROM outbox ORDER BY message_id")
        migrate(writer,SCOPE,root/"v3.sqlite",target_version=4)
        self.assertEqual(rows(path,"SELECT message_id,payload,state,lease_token,receipt_id,attempts FROM outbox ORDER BY message_id"),old)
        self.assertEqual(rows(root/"v3.sqlite","PRAGMA user_version"),[(3,)])
        self.assertEqual(rows(path,"PRAGMA foreign_key_check"),[])
        fixture=json.loads((FIX/"v11-manual.json").read_bytes())
        snapshot=fixture["events"][1]
        snapshot["issues"]=snapshot.pop("snapshot")["issues"]
        prior=dict(snapshot,at="2026-12-19T08:01:00.000Z",day="2026-12-19")
        receipt=dict(fixture["events"][2],at=prior["at"],day=prior["day"])
        self.push_live(root,config,path,dict(ingressVersion=1,batchId=str(uuid4()),events=[prior]))
        base=["-m","scheduler_runner.tasks.edge_capture.delivery","--mode","test",
              "--db",str(path),"--state-root",str(root),"--agent",SCOPE.agent,"--point",SCOPE.point,
              "--profile",SCOPE.profile]
        def run(*cmd,code=0):
            proc=subprocess.run([sys.executable,*base,*map(str,cmd)],cwd=REPO,capture_output=True,text=True,timeout=10)
            self.assertEqual(proc.returncode,code,proc.stdout+proc.stderr)
            return json.loads(proc.stdout)
        def summary(command,version):
            return run(command,"--day","2026-12-19","--source","orders","--map",FIX/f"profile-v{version}.json")
        self.assertEqual(summary("build",1)["status"],"queued")
        self.assertEqual(summary("build",17)["status"],"unchanged")
        self.push_live(root,config,path,dict(ingressVersion=1,batchId=str(uuid4()),events=[receipt]))
        self.assertEqual(summary("build",17)["revision"],2)
        originals=rows(path,"SELECT message_id,payload FROM outbox WHERE stream='edge_capture_diagnostics' ORDER BY message_id")
        token=root/"token"; token.write_text(uuid4().hex)
        cert,key=root/"cert.pem",root/"key.pem"
        subprocess.run(["openssl","req","-x509","-nodes","-newkey","rsa:2048","-days","1","-subj","/CN=127.0.0.1",
                        "-addext","subjectAltName=IP:127.0.0.1","-out",str(cert),"-keyout",str(key)],
                       check=True,capture_output=True,timeout=15)
        def send(url,code=0):
            return run("send","--url",url,"--token-file",token,"--trust-file",cert,code=code)
        def due():
            t=rows(path,"SELECT max(retry_at_ms) FROM outbox WHERE stream='edge_capture_diagnostics'")[0][0]/1000
            time.sleep(max(0,t-time.time())+.03)
        self.assertEqual(send("https://example.invalid:443/edge/ingest",2)["status"],"rejected")
        for fault in ("429","before-commit","after-commit","partial",None):
            due()
            with receiver(root,cert,key,token,fault) as url:
                result=send(url)
                if fault is None:
                    self.assertEqual(result["acked"],1)
                elif fault=="partial":
                    self.assertEqual((result["acked"],result["pending"]),(1,1))
                else:
                    self.assertEqual(result["pending"],2)
                if fault=="after-commit":
                    self.assertEqual(rows(root/"receiver.sqlite","SELECT mid,body FROM edge_wire_inbox ORDER BY mid"),originals)
        self.assertEqual(rows(path,"SELECT message_id,payload FROM outbox WHERE stream='edge_capture_diagnostics' ORDER BY message_id"),originals)
        self.assertEqual(rows(path,"SELECT message_id,payload,state,lease_token,receipt_id,attempts FROM outbox WHERE stream<>'edge_capture_diagnostics' ORDER BY message_id"),old)
        self.assertEqual(rows(path,"SELECT state, count(*) FROM outbox WHERE stream='edge_capture_diagnostics' GROUP BY state"),[("acked",2)])
        # Same agent DB, parallel scoped Sender cycles, with typed loopback-free
        # injected transport here; physical Edge TLS was verified above.
        from concurrent.futures import ThreadPoolExecutor
        from scheduler_runner.utils.delivery.sender import Sender, Response
        def scoped(store, stream):
            def transport(raw, *, timeout_ms):
                messages=json.loads(raw)["messages"]
                self.assertEqual({doc["stream"] for doc in messages},{stream})
                return Response(200,canonical({"receipts":[dict(messageId=doc["messageId"],
                  status="accepted",receiptId=uuid4().hex) for doc in messages]}))
            return Sender(store,transport,lambda:time.time_ns()//1_000_000).cycle()
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs=[pool.submit(scoped,writer,"pvz_daily_kpi"),pool.submit(scoped,camera,"technical_state")]
            self.assertEqual([job.result()["acked"] for job in jobs],[1,1])



if __name__=="__main__":
    unittest.main()
