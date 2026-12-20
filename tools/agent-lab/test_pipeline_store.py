import concurrent.futures
from multiprocessing import get_context
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from pipeline_contract import ENVELOPE, millis, stamp
from pipeline_store import SampleConflict, Store

D = json.loads(Path(__file__).with_name("contracts").joinpath("camera_examples.json").read_text())["fresh"]
T = millis(D["observedAt"])
def sample(name, delta=0, **kw):
    d={k:v for k,v in D.items() if k not in ENVELOPE}
    d.update(sampleId=name, observedAt=stamp(T+delta),validUntil=stamp(T+delta+4500000))
    return d | kw

def child_record(root):
    return Store(Path(root)).record(sample("process-id"),T,1000)["status"]

class StoreTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.store=Store(self.root,queue_limit=2,timeout_ms=50)

    def test_decisions_restart_and_backup(self):
        a=self.store.record(sample("id-a"),T,1000)
        self.assertEqual(a["status"],"queued")
        self.assertEqual(self.store.record(sample("id-a"),T,1000)["status"],"duplicate")
        with self.assertRaises(SampleConflict):
            self.store.record(sample("id-new",value=False,reason="stale"),T,1000)
        self.assertEqual(self.store.record(sample("id-b",500),T+500,1000)["status"],"recorded")
        self.assertEqual(self.store.record(sample("id-c",1000),T+1000,1000)["status"],"queued")
        self.assertEqual(self.store.record(sample("id-old",100),T+1000,1000)["status"],"stale")
        self.assertEqual(Store(self.root).snapshot()["pending"]["count"],2)
        b=self.store.backup()
        self.assertEqual(Store(self.root,b.name).snapshot(),self.store.snapshot())

    def test_rollback_capacity_and_lease(self):
        a=self.store.record(sample("a"),T,1000)
        b=self.store.record(sample("b",1000),T+1000,1000)
        with self.assertRaises(OverflowError):
            self.store.record(sample("c",2000),T+2000,1000)
        with self.store.connect() as db:
            self.assertFalse(db.execute("SELECT 1 FROM technical_measurement where sample_id='c'").fetchone())
        leases=self.store.claim(T+2000,1,1000)
        self.assertEqual(leases[0]["message_id"],a["message"]["messageId"])
        old=leases[0]
        self.assertEqual(self.store.claim(T+2001,20,1000,max_bytes=1),[])
        again=Store(self.root).claim(T+3000,2,1000)
        self.assertEqual(again[0]["attempts"],2)
        self.assertEqual(old["payload_json"],again[0]["payload_json"])
        self.assertFalse(self.store.settle(old["message_id"],old["lease_token"],"acked",T+3010,receipt_id="stale"))
        self.assertTrue(self.store.settle(again[0]["message_id"],again[0]["lease_token"],"acked",T+3010,receipt_id="r-1"))

    def test_upgrade_v1_preserves_pending(self):
        p=self.root/"prototype.sqlite"
        with sqlite3.connect(p) as db:
            db.executescript(Path(__file__).with_name("sqlite").joinpath("schema.sql").read_text())
            db.execute("INSERT INTO outbox(message_id,schema_version,stream,entity_key,revision,payload_json,queued_at_ms,retry_at_ms) VALUES('keep',1,'business_kpi','dummy',1,'{}',0,0)")
        older=Store(self.root,p.name)
        self.assertEqual(older.snapshot()["pending"]["count"],1)
        with older.connect() as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],2)

    def test_blocking_and_bad_paths(self):
        with self.store.write():
            with self.assertRaises(sqlite3.OperationalError):
                self.store.record(sample("a"),T,1000)
        with self.assertRaises(ValueError):
            Store(self.root,"../other.sqlite")
        (self.root/"unsafe.sqlite").symlink_to(self.store.path)
        with self.assertRaises(ValueError):
            Store(self.root,"unsafe.sqlite")
        a=self.store.record(sample("a"),T,1000)
        self.assertEqual(a["status"],"queued")

    def test_failed_migration_rolls_back(self):
        p=self.root/"bad.sqlite"
        with sqlite3.connect(p) as db:
            db.executescript(Path(__file__).with_name("sqlite").joinpath("schema.sql").read_text())
            db.execute("CREATE TABLE technical_projection(collision INTEGER)")
        with self.assertRaises(sqlite3.OperationalError):
            Store(self.root,p.name)
        with sqlite3.connect(p) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],1)
            self.assertIsNone(db.execute("SELECT name FROM sqlite_schema WHERE name='technical_measurement'").fetchone())

    def test_subprocess_handoff_one_logical_writer(self):
        # Shared Store API arbitrates serialized commits across cooperating scripts.
        with get_context("spawn").Pool(2) as pool:
            result=pool.map(child_record,[str(self.root)]*4)
        self.assertEqual(sorted(result),["duplicate","duplicate","duplicate","queued"])

    def test_concurrent_duplicate(self):
        def run(_):
            return self.store.record(sample("simultaneous"),T,1000)["status"]
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            self.assertEqual(sorted(pool.map(run,range(4))),["duplicate","duplicate","duplicate","queued"])

if __name__=="__main__":
    unittest.main()
