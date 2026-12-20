from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import unittest
from uuid import uuid4

from . import test_outgoing as old
from . import test_store
from .ingress import Rejected, Scope, canonical, from_live
from .outgoing import SummaryStore
from .store import EdgeStore, migrate
from .test_price_model import fixture
from .price_model import observe
from ..cameras.camera_sqlite_store import CameraStore
from ..cameras.camera_contract import CameraFact,V1
from ..reports.tests import test_kpi_sqlite_store as kpi

SCOPE=test_store.SCOPE


class PriceStoreTests(unittest.TestCase):
    setUp=old.OutgoingTests.setUp
    seed=old.OutgoingTests.seed
    sql=old.OutgoingTests.sql
    edge=old.OutgoingTests.edge
    cli=old.OutgoingTests.cli

    def v4(self):
        agent=self.seed()
        migrate(agent,SCOPE,self.root/"v2.sqlite")
        migrate(agent,SCOPE,self.root/"v3.sqlite",target_version=4)
        return agent

    def v5(self):
        agent=self.v4()
        outcome=self.cli("migrate-v5","--backup",self.root/"v4.sqlite")
        self.assertEqual(outcome.returncode,0,outcome.stderr+outcome.stdout)
        return agent

    def price_batch(self):
        raw=fixture()
        raw["observationId"]="b"*64
        price=observe(raw,SCOPE)
        raw["issues"]=raw.pop("snapshot")["issues"]
        live=from_live(canonical(dict(ingressVersion=1,batchId=str(uuid4()),events=[raw])),SCOPE)
        return live,price

    def test_dimensional_data_live_commit_failure_and_provenance(self):
        agent=self.v4()
        batch,price=self.price_batch()
        with self.assertRaisesRegex(Rejected,"edge_price_requires_v5"):
            self.edge().commit_prices(batch,(price,))
        migrate(agent,SCOPE,self.root/"v4.sqlite",target_version=5)
        self.sql("CREATE TRIGGER price_fail BEFORE INSERT ON edge_price_observation BEGIN SELECT RAISE(ABORT,'forced'); END",write=True)
        with self.assertRaisesRegex(sqlite3.IntegrityError,"forced"):
            self.edge().commit_prices(batch,(price,))
        for table in ("edge_price_observation","edge_ingress_receipt","edge_observation"):
            self.assertEqual(self.sql("SELECT count(*) FROM "+table),[(0,)])
        self.sql("DROP TRIGGER price_fail",write=True)
        first=self.edge().commit_prices(batch,(price,))
        self.assertEqual(first["priceInserted"],1)
        self.assertEqual(self.edge().commit_prices(batch,(price,))["receiptId"],first["receiptId"])
        changed=replace(price,order_id="65432")
        with self.assertRaisesRegex(Rejected,"edge_batch_conflict"):
            self.edge().commit_prices(batch,(changed,))
        with self.assertRaisesRegex(Rejected,"price_observation_conflict"):
            self.edge().commit_prices(replace(batch,batch_id=str(uuid4())),(changed,))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(1,)])
        self.edge().commit_prices(replace(batch,batch_id=str(uuid4())),(replace(price,at="2026-12-20T08:02:00.000Z"),))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_provenance"),[(2,)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"),[(0,)])

    def test_quotas_scope_and_unknown_archive_quality(self):
        self.v5()
        batch,price=self.price_batch()
        self.edge().commit_prices(batch,(price,))
        raw=fixture("full-info")
        alternate=observe(raw,SCOPE)
        limited=self.edge(price_limit=1)
        with self.assertRaisesRegex(Rejected,"edge_price_limit"):
            limited.apply_prices("b"*64,(alternate,))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_progress"),[(0,)])
        self.assertEqual(self.edge(price_limit=2).apply_prices("b"*64,(alternate,))["inserted"],1)
        historical=replace(price,completeness="unknown")
        self.assertEqual(self.edge().apply_prices("c"*64,(historical,))["duplicates"],1)
        self.assertEqual(json.loads(self.sql("SELECT quality FROM edge_price_observation WHERE key='"+price.key+"'")[0][0])["completeness"],"partial")
        with self.assertRaisesRegex(Rejected,"price_scope_mismatch"):
            self.edge().apply_prices("d"*64,(replace(price,scope=Scope("agent","other","profile")),))

    def test_three_routes_unchanged_in_nonempty_backup_and_live_markers(self):
        agent=self.v4()
        kw=dict(state_root=self.root,mode="test",agent_code=SCOPE.agent)
        writer=kpi.KPIStore(self.path,profile=kpi.load_profile(kpi.V1),**kw)
        writer.record(kpi.BASE)
        camera=CameraStore(self.path,profile=V1,refresh_ms=1000,**kw)
        now=time.time_ns()//1_000_000+1000
        camera.record(CameraFact(SCOPE.agent,"pvz","camera","local_archive",True,"good","fresh",
                      "2026-12-20T08:01:00.000Z","2026-12-20T08:02:00.000Z"),now_ms=now)
        live=test_store.live_batch()
        self.edge().commit(live)
        summary=SummaryStore(self.path,state_root=self.root,mode="test",scope=SCOPE)
        summary.build("2026-12-20","orders",old.load_profile(old.FIX/"profile-v1.json"),
                      now=datetime(2026,12,22,tzinfo=timezone.utc))
        now=max(now,int(datetime(2026,12,22,tzinfo=timezone.utc).timestamp()*1000)+1000)
        first,=writer.claim(now,2,1000)
        second,=camera.claim(now,2,1500)
        self.assertTrue(camera.settle(second["message_id"],second["lease_token"],"acked",now,receipt_id="fixed"))
        expected=self.sql("SELECT * FROM outbox ORDER BY message_id")
        self.assertTrue(migrate(agent,SCOPE,self.root/"v4.sqlite",target_version=5))
        self.assertEqual(self.sql("SELECT * FROM outbox ORDER BY message_id"),expected)
        with closing(sqlite3.connect(self.root/"v4.sqlite")) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],4)
            self.assertEqual(db.execute("SELECT * FROM outbox ORDER BY message_id").fetchall(),expected)
        self.assertTrue(writer.settle(first["message_id"],first["lease_token"],"acked",now,receipt_id="pending-before-migration"))
        self.assertEqual(len(summary.queue.claim(now,5,1000)),1)
        batch,price=self.price_batch()
        self.edge().commit_prices(batch,(price,))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_live_keys"),[(3,)])
        self.assertFalse(migrate(agent,SCOPE,self.root/"not-touched.sqlite",target_version=5))
        self.assertFalse((self.root/"not-touched.sqlite").exists())

    def test_exact_f02_v4_receipt_replays_after_v5(self):
        previous=os.environ.get("EDGE_PRICE_V4_CHECKOUT")
        if not previous:
            self.skipTest("set EDGE_PRICE_V4_CHECKOUT to exact original checkout for historical subprocess")
        sha=subprocess.check_output(["git","-C",previous,"rev-parse","HEAD"],text=True).strip()
        self.assertEqual(sha,"f02dad3f7b911eddb7f5524bc29fd647a4f74dae")
        agent=self.v4()
        raw=fixture("full-info")
        raw["issues"]=raw.pop("snapshot").get("issues",[])
        payload=canonical(dict(ingressVersion=1,batchId=str(uuid4()),events=[raw]))
        old_code="""import sys,json
from pathlib import Path
from scheduler_runner.tasks.edge_capture.store import EdgeStore
from scheduler_runner.tasks.edge_capture.ingress import Scope,from_live
p=Path(sys.argv[1])
s=Scope(*sys.argv[2:])
print(json.dumps(EdgeStore(p,state_root=p.parent,mode='test',scope=s).commit(from_live(sys.stdin.buffer.read(),s))))
"""
        env=dict(os.environ,PYTHONPATH=previous,PYTHONDONTWRITEBYTECODE="1")
        proc=subprocess.run([sys.executable,"-c",old_code,str(self.path),SCOPE.agent,SCOPE.point,SCOPE.profile],
                            cwd=previous,input=payload,capture_output=True,env=env,check=True)
        orig=json.loads(proc.stdout)
        before=self.sql("SELECT digest FROM edge_ingress_receipt")
        migrate(agent,SCOPE,self.root/"v4.sqlite",target_version=5)
        after=self.edge().commit(from_live(payload,SCOPE))
        self.assertEqual(after["receiptId"],orig["receiptId"])
        self.assertEqual(after["status"],"duplicate")
        self.assertEqual(self.sql("SELECT digest FROM edge_ingress_receipt"),before)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(0,)])


if __name__=="__main__":
    unittest.main()
