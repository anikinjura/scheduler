from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import unittest

from .ingress import from_live, Rejected
from .store import EdgeStore, migrate
from ...agent.storage.shared_sqlite import SharedSQLiteStore, StoreError
from .test_ingress import FIX, SCOPE
from ..reports.tests import test_kpi_sqlite_store as kpi
from ..reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
from ..cameras.camera_sqlite_store import CameraStore
from ..cameras.camera_contract import CameraFact, V1


def live_batch():
    document=json.loads((FIX/"v11-manual.json").read_bytes())
    snap=document["events"][1]
    snap["issues"]=snap.pop("snapshot")["issues"]
    value={"ingressVersion":1,"batchId":"00000000-0000-4000-8000-000000000022","events":document["events"]}
    return from_live(json.dumps(value).encode(),SCOPE)


class EdgeSQLiteTests(unittest.TestCase):
    setUp=kpi.KPIStoreTests.setUp
    sql=kpi.KPIStoreTests.sql

    def seed(self):
        args=dict(state_root=self.root,mode="test",agent_code=SCOPE.agent)
        writer=KPIStore(self.path,profile=kpi.load_profile(kpi.V1),**args)
        with self.assertRaisesRegex(Rejected,"edge_requires_v2"):
            migrate(writer,SCOPE,self.root/"no.sqlite")
        migrate_camera_schema(writer,self.root/"v1.sqlite")
        return writer

    def edge(self,**kwargs):
        return EdgeStore(self.path,state_root=self.root,mode="test",scope=SCOPE,**kwargs)

    def cli(self,action,*rest):
        return subprocess.run([sys.executable,"-m","scheduler_runner.tasks.edge_capture.manage",
           "--mode","test","--db",str(self.path),"--state-root",str(self.root),
           "--agent",SCOPE.agent,"--point",SCOPE.point,"--profile",SCOPE.profile,action,*map(str,rest)],
            timeout=10,capture_output=True,text=True)

    def test_edge_imports_without_kpi_writer(self):
        probe = ("import sys; from scheduler_runner.tasks.edge_capture import "
                 "manage, native_host, outgoing, price_import; "
                 "assert 'scheduler_runner.tasks.reports.storage.kpi_sqlite_store' not in sys.modules")
        subprocess.run([sys.executable, "-B", "-c", probe], cwd=kpi.REPO,
                       check=True, timeout=10)

    def test_file_handle_cannot_claim_legacy_kpi_or_pause_delivery(self):
        args = dict(state_root=self.root, mode="test", agent_code=SCOPE.agent)
        writer = KPIStore(self.path, profile=kpi.load_profile(kpi.V1), **args)
        writer.record(kpi.BASE)
        handle = SharedSQLiteStore(self.path, **args)
        before = self.sql("SELECT * FROM outbox")
        with self.assertRaisesRegex(StoreError, "missing_queue_scope"):
            handle.claim(time.time_ns() // 1_000_000 + 1000, 1, 2000)
        with self.assertRaisesRegex(StoreError, "missing_queue_scope"):
            handle.defer_delivery(1000)
        self.assertEqual(self.sql("SELECT * FROM outbox"), before)
        migrate_camera_schema(writer, self.root/"v1.sqlite")
        with self.assertRaisesRegex(Rejected, "edge_test_scope_required"):
            migrate(CameraStore(self.path, **args), SCOPE, self.root/"blocked.sqlite")
        self.assertFalse((self.root/"blocked.sqlite").exists())
        self.assertTrue(migrate(handle, SCOPE, self.root/"v2.sqlite"))
        self.assertIs(type(self.edge().agent), SharedSQLiteStore)

    def test_user_migration_preserves_both_streams_and_leases(self):
        kpi_writer=self.seed()
        camera=CameraStore(self.path,state_root=self.root,mode="test",agent_code=SCOPE.agent,profile=V1,refresh_ms=500)
        now=time.time_ns()//1_000_000+1000
        for ix in range(4):
            kpi_writer.record(replace(kpi.BASE,pickup_point_code=f"site{ix}"))
            camera.record(CameraFact(SCOPE.agent,"point",f"cam{ix}","local_archive",True,"good","fresh",
                          "2026-12-20T08:01:00.000Z","2026-12-20T08:02:00.000Z"),now_ms=now)
        for writer in (kpi_writer,camera):
            rows=writer.claim(now,3,2000)
            for row,kind,kw in zip(rows,("acked","quarantined","leased"),({"receipt_id":"old"},{"error_code":"conflict"},{})):
                if kind!="leased":
                    self.assertTrue(writer.settle(row["message_id"],row["lease_token"],kind,now,**kw))
        before=self.sql("SELECT * FROM outbox ORDER BY message_id")
        with self.assertRaisesRegex(Rejected,"edge_requires_v3"):
            self.edge()
        result=self.cli("migrate","--backup",self.root/"v2.sqlite")
        self.assertEqual((result.returncode,json.loads(result.stdout)["status"]),(0,"migrated"),result.stderr)
        self.assertEqual(self.sql("SELECT * FROM outbox ORDER BY message_id"),before)
        with closing(sqlite3.connect(self.root/"v2.sqlite")) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],2)
            self.assertEqual(db.execute("SELECT * FROM outbox ORDER BY message_id").fetchall(),before)
        self.assertEqual(self.cli("migrate","--backup",self.root/"none.sqlite").returncode,0)
        self.assertFalse((self.root/"none.sqlite").exists())
        kpi_row,=kpi_writer.claim(now,5,1000)
        cam_row,=camera.claim(now,5,1000)
        self.assertFalse(camera.settle(kpi_row["message_id"],kpi_row["lease_token"],"acked",now,receipt_id="bad"))
        self.assertFalse(kpi_writer.settle(cam_row["message_id"],cam_row["lease_token"],"acked",now,receipt_id="bad"))

    def test_live_receipt_and_apply_overlap_with_rollback(self):
        writer=self.seed()
        migrate(writer,SCOPE,self.root/"v2.sqlite")
        batch=live_batch()
        self.sql("CREATE TRIGGER fail BEFORE INSERT ON edge_ingress_receipt BEGIN SELECT RAISE(ABORT,'no'); END",
                 write=True)
        with self.assertRaises(sqlite3.IntegrityError):
            self.edge().commit(batch)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_observation"),[(0,)])
        self.sql("DROP TRIGGER fail",write=True)
        previous=self.edge().commit(batch)
        duplicate=self.edge().commit(batch)
        self.assertEqual((duplicate["status"],duplicate["receiptId"]),("duplicate",previous["receiptId"]))
        with self.assertRaisesRegex(Rejected,"edge_batch_conflict"):
            self.edge().commit(replace(batch,rows=batch.rows[:-1]))
        outcome=self.cli("apply",FIX/"v11-daily.json")
        self.assertEqual(json.loads(outcome.stdout)["duplicates"],3)
        self.assertEqual(json.loads(self.cli("apply",FIX/"v11-daily.json").stdout)["status"],"duplicate")

    def test_historical_unknown_and_known_are_conflict_not_double_count(self):
        writer=self.seed()
        migrate(writer,SCOPE,self.root/"v2.sqlite")
        self.assertEqual(self.cli("apply",FIX/"v10.json").returncode,0)
        second=self.cli("apply",FIX/"v11-daily.json")
        self.assertEqual((second.returncode,json.loads(second.stdout)["code"]),(2,"edge_row_conflict"))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_observation"),[(1,)])
        self.assertIn(b'"unknown"',self.sql("SELECT body FROM edge_observation")[0][0])

    def test_volume_chunks_and_scope_limits(self):
        writer=self.seed()
        migrate(writer,SCOPE,self.root/"v2.sqlite")
        first=live_batch()
        base=first.rows[0]
        rows=tuple(replace(base,key=f"diagnostic:fixture:{i}") for i in range(3500))
        file=replace(first,source="file",rows=rows)
        small=self.edge(limit=600)
        with self.assertRaisesRegex(Rejected,"edge_storage_limit"):
            small.apply_file(file)
        self.assertEqual(self.sql("SELECT next_index FROM edge_file_progress"),[(600,)])
        self.assertEqual(self.edge().apply_file(file)["inserted"],3500)
        with self.assertRaisesRegex(Rejected,"edge_binding_mismatch"):
            EdgeStore(self.path,state_root=self.root,mode="test",scope=replace(SCOPE,point="other"))
        with self.assertRaisesRegex(Rejected,"edge_test_scope_required"):
            EdgeStore(self.path,state_root=self.root,mode="production",scope=SCOPE)


if __name__=="__main__":
    unittest.main()
