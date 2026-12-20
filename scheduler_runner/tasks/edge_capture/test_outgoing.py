from datetime import datetime, timezone
from dataclasses import replace
import json
import sqlite3
import unittest
from unittest.mock import patch

from . import test_store
from .contract import load_profile, validate, STREAM, Rejected
from .outgoing import SummaryStore
from .store import migrate
from .test_ingress import FIX, SCOPE


class OutgoingTests(unittest.TestCase):
    setUp=test_store.EdgeSQLiteTests.setUp
    seed=test_store.EdgeSQLiteTests.seed
    sql=test_store.EdgeSQLiteTests.sql
    edge=test_store.EdgeSQLiteTests.edge
    cli=test_store.EdgeSQLiteTests.cli

    def init(self):
        agent=self.seed()
        migrate(agent,SCOPE,self.root/"v2.sqlite")
        result=self.cli("migrate-v4","--backup",self.root/"v3.sqlite")
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        return SummaryStore(self.path,state_root=self.root,mode="test",scope=SCOPE)

    def test_profile_switch_unknown_late_and_privacy(self):
        db=self.init()
        day="2026-12-20"
        now=datetime(2026,12,22,tzinfo=timezone.utc)
        one=load_profile(FIX/"profile-v1.json")
        two=load_profile(FIX/"profile-v17.json")
        self.assertEqual(db.build(day,"orders",one,now=now)["status"],"no_evidence")
        initial=test_store.live_batch()
        self.edge().commit(replace(initial,rows=initial.rows[:2]))
        preview=db.build(day,"orders",two,now=now,preview=True)["message"]
        self.assertIsNone(preview["payload"]["counts"]["saved"])
        self.assertEqual(preview["payload"]["quality"]["coverage"],"unknown")
        self.assertEqual(db.build(day,"orders",one,now=now)["revision"],1)
        self.assertEqual(db.build(day,"orders",two,now=now)["status"],"unchanged")
        previous=self.sql("SELECT payload FROM outbox")[0][0]
        self.edge().commit(replace(initial,batch_id="later",rows=initial.rows[2:]))
        self.assertEqual(db.build(day,"orders",two,now=now)["revision"],2)
        docs=[json.loads(r[0]) for r in self.sql("SELECT payload FROM outbox ORDER BY revision")]
        self.assertEqual(docs[1]["payload"]["counts"]["saved"],1)
        self.assertEqual(docs[1]["payload"]["counts"]["skipped"],0)
        self.assertEqual(self.sql("SELECT payload FROM outbox WHERE revision=1"),[(previous,)])
        self.assertEqual([x["schemaVersion"] for x in docs],[1,17])
        self.assertEqual(docs[0]["entityKey"],docs[1]["entityKey"])
        for doc in docs:
            validate(doc,{1:one,17:two})
            self.assertEqual(doc["stream"],STREAM)
            self.assertNotIn("observationId",str(doc))
            self.assertNotIn("batchId",str(doc))
        with self.assertRaisesRegex(Rejected,"unsupported_version"):
            validate(docs[1],{1:one})
        alteration=replace(two,paths=(("renamedSource",),*two.paths[1:]))
        with self.assertRaisesRegex(Rejected,"profile_version_rebound"):
            db.build(day,"orders",alteration,now=now)
        self.assertEqual(db.build_due(two,now=now)[-1]["status"],"unchanged")

    def test_v3_historical_rows_do_not_gain_unproven_live_provenance(self):
        agent=self.seed()
        migrate(agent,SCOPE,self.root/"v2.sqlite")
        batch=test_store.live_batch()
        self.edge().commit(batch)
        before=self.sql("SELECT * FROM edge_capture_receipt")
        migrate(agent,SCOPE,self.root/"v3.sqlite",target_version=4)
        after=self.sql("SELECT * FROM edge_capture_receipt")
        self.assertEqual(before,after)
        db=SummaryStore(self.path,state_root=self.root,mode="test",scope=SCOPE)
        one=load_profile(FIX/"profile-v1.json")
        now=datetime(2026,12,22,tzinfo=timezone.utc)
        self.assertEqual(db.build("2026-12-20","orders",one,now=now)["status"],"no_evidence")
        self.assertEqual(self.edge().commit(batch)["status"],"duplicate")
        self.assertEqual(db.build("2026-12-20","orders",one,now=now)["status"],"queued")

    def test_outbox_failure_rolls_back_fact_and_archive_is_not_live(self):
        db=self.init()
        one=load_profile(FIX/"profile-v1.json")
        day="2026-12-20"
        now=datetime(2026,12,22,tzinfo=timezone.utc)
        self.assertEqual(self.cli("apply",FIX/"v11-daily.json").returncode,0)
        self.assertEqual(db.build(day,"orders",one,now=now)["status"],"no_evidence")
        self.edge().commit(test_store.live_batch())
        self.sql("CREATE TRIGGER blocked BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'forced'); END",write=True)
        with self.assertRaises(sqlite3.IntegrityError):
            db.build(day,"orders",one,now=now)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_summaries"),[(0,)])
        self.assertEqual(self.sql("SELECT count(*) FROM edge_wire_profiles"),[(0,)])


if __name__=="__main__":
    unittest.main()
