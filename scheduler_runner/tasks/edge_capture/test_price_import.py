import json
import subprocess
import sys
import unittest

from . import test_price_store
from .ingress import canonical, from_priced_live, Rejected
from uuid import uuid4
from .price_import import price_file
from .test_price_model import fixture

SCOPE=test_price_store.SCOPE


class PriceImportTests(unittest.TestCase):
    setUp=test_price_store.PriceStoreTests.setUp
    sql=test_price_store.PriceStoreTests.sql
    seed=test_price_store.PriceStoreTests.seed
    v4=test_price_store.PriceStoreTests.v4
    v5=test_price_store.PriceStoreTests.v5
    cli=test_price_store.PriceStoreTests.cli
    edge=test_price_store.PriceStoreTests.edge
    price_batch=test_price_store.PriceStoreTests.price_batch

    def write(self,name,events,version=11,day=None):
        path=self.root/name
        document=dict(version=version,events=events,stats={})
        if day:
            document.update(day=day,timezone="Europe/Moscow")
        path.write_bytes(canonical(document))
        return path

    def invoke(self,action,path,*,chunk=1,recover=False):
        command=[sys.executable,"-m","scheduler_runner.tasks.edge_capture.price_import","--agent",SCOPE.agent,
                 "--point",SCOPE.point,"--profile",SCOPE.profile,action]
        if action=="apply":
            command+=["--mode","test","--db",str(self.path),"--state-root",str(self.root),"--chunk-size",str(chunk)]
        if recover:
            command.append("--recover-mixed-v11")
        result=subprocess.run([*command,str(path)],capture_output=True,text=True,timeout=10)
        return result.returncode,json.loads(result.stdout)

    def test_readonly_result_unchanged_with_build_provenance(self):
        for day in (None, "2026-12-20"):
            source = self.write("v11.json", [fixture()], day=day)
            before = self.invoke("check", source)
            self.assertEqual(before[0], 0)
            updated = json.loads(source.read_text())
            updated.update(exporterBuild="0.11.0", eventBuilds=[None])
            source.write_bytes(canonical(updated))
            self.assertEqual(self.invoke("check", source), before)
            self.assertFalse(self.path.exists())

    def test_mixed_daily_cli_replay(self):
        path = self.root / "mixed.json"
        from .test_mixed_v11 import FIXTURE
        doc = json.loads(FIXTURE.read_bytes())
        doc["events"][0]["_captureBuild"] = "0.11.0"
        raw = canonical(doc)
        path.write_bytes(raw)
        self.assertEqual(self.invoke("check", path)[0], 2)
        self.assertEqual(self.invoke("check", path, recover=True)[1]["observations"], 1)
        self.assertFalse(self.path.exists())
        self.v5()
        self.assertEqual(self.cli("apply", "--recover-mixed-v11", path).returncode, 0)
        self.assertEqual(self.cli("apply", "--recover-mixed-v11", path).returncode, 0)
        self.assertEqual(self.invoke("apply", path, recover=True)[1]["inserted"], 1)
        self.assertEqual(self.invoke("apply", path, recover=True)[1]["status"], "duplicate")
        # A subsequently regenerated valid v11 has a different file digest,
        # but must not duplicate the previously recovered domain observations.
        doc["events"][0].pop("_captureBuild")
        doc.update(exporterBuild="0.11.1", eventBuilds=["0.11.0", None, None])
        corrected = self.root / "corrected.json"
        corrected.write_bytes(canonical(doc))
        self.assertEqual(self.cli("apply", corrected).returncode, 0)
        self.assertEqual(self.invoke("apply", corrected)[1]["duplicates"], 1)
        for table in ("edge_diagnostic", "edge_observation", "edge_capture_receipt", "edge_price_observation"):
            self.assertEqual(self.sql("SELECT count(*) FROM " + table), [(1,)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"), [(0,)])
        self.assertEqual(path.read_bytes(), raw)

    def test_check_dry_run_and_recover_legacy_then_enrich_live(self):
        raw=fixture()
        legacy=json.loads(json.dumps(raw))
        del legacy["completeness"]
        del legacy["snapshot"]["issues"]
        # Real v10 export has no completeness or receipt. A price can be missing;
        # historical observation quality is not guessed.
        source=self.write("v10.json",[legacy],10)
        result=self.invoke("check",source)
        self.assertEqual(result,(0,dict(status="dry-run",observations=1,exact=2,fractional=1,unknown=1,duplicates=0)))
        self.assertFalse(self.path.exists())
        self.v5()
        self.assertEqual(self.invoke("apply",source)[1]["inserted"],1)
        self.assertEqual(self.invoke("apply",source)[1]["status"],"duplicate")
        self.assertEqual(json.loads(self.sql("SELECT quality FROM edge_price_observation")[0][0])["completeness"],"unknown")
        self.assertEqual(self.sql("SELECT count(*) FROM edge_observation"),[(0,)])
        self.assertEqual(self.sql("SELECT count(*) FROM edge_live_keys"),[(0,)])
        modern=self.write("v11.json",[raw],day="2026-12-20")
        self.assertEqual(self.invoke("apply",modern)[1]["duplicates"],1)
        self.assertEqual(json.loads(self.sql("SELECT quality FROM edge_price_observation")[0][0])["completeness"],"partial")
        self.assertEqual(self.invoke("apply",source)[1]["status"],"duplicate")
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_provenance"),[(2,)])
        self.assertEqual(self.sql("SELECT count(*) FROM outbox"),[(0,)])

    def test_v11_manual_daily_live_overlap_and_same_file_diagnostic(self):
        self.v5()
        raw=fixture("full-info")
        batch,prices=from_priced_live(canonical(dict(ingressVersion=2,batchId=str(uuid4()),events=[raw])),SCOPE)
        self.edge().commit_prices(batch,prices)
        daily=self.write("same.json",[raw],day=raw["day"])
        self.assertEqual(self.cli("apply",daily).returncode,0)
        old=self.sql("SELECT * FROM edge_observation")
        self.assertEqual(self.invoke("apply",daily)[1]["duplicates"],1)
        self.assertEqual(self.sql("SELECT * FROM edge_observation"),old)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(1,)])
        future=dict(fixture("full-info"),day="2026-12-21",at="2026-12-20T21:00:00.000Z")
        multi=self.write("multiday.json",[raw,future])
        self.assertEqual(self.invoke("apply",multi)[1]["inserted"],1)
        wrong=self.write("wrong-day.json",[raw,future],day=raw["day"])
        self.assertEqual(self.invoke("check",wrong),(2,dict(status="rejected",code="date_mismatch")))

    def test_legacy_diagnostic_conflict_keeps_separate_price_import(self):
        self.v5()
        modern=fixture("full-info")
        legacy=dict(modern)
        del legacy["completeness"]
        old=self.write("prior-v10.json",[legacy],10)
        self.assertEqual(self.cli("apply",old).returncode,0)
        state=self.sql("SELECT * FROM edge_observation")
        batch,prices=from_priced_live(canonical(dict(ingressVersion=2,batchId=str(uuid4()),events=[modern])),SCOPE)
        with self.assertRaisesRegex(Rejected,"edge_row_conflict"):
            self.edge().commit_prices(batch,prices)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(0,)])
        self.assertEqual(self.invoke("apply",self.write("recovery.json",[modern]))[0],0)
        self.assertEqual(self.sql("SELECT * FROM edge_observation"),state)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_live_keys"),[(0,)])

    def test_segment_resumes_after_explicit_capacity_change(self):
        self.v5()
        one=fixture("full-info")
        two=dict(one,observationId="b"*64)
        selected=self.write("two.json",[one,two])
        found=price_file(selected.read_bytes(),SCOPE)
        with self.assertRaisesRegex(Rejected,"edge_price_limit"):
            self.edge(price_limit=1).apply_prices(found.digest,found.observations,chunk_size=1)
        self.assertEqual(self.sql("SELECT next_index FROM edge_price_progress"),[(1,)])
        result=self.invoke("apply",selected)
        self.assertEqual((result[0],result[1]["inserted"]),(0,2))
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_provenance"),[(2,)])

    def test_resume_and_conflict_preserves_first_segment(self):
        self.v5()
        batch,price=self.price_batch()
        self.edge().commit_prices(batch,(price,))
        price1=fixture("full-info")
        conflict=fixture()
        conflict["observationId"]="b"*64
        conflict["snapshot"]["price"]=1
        path=self.write("conflict.json",[price1,conflict])
        self.assertEqual(self.invoke("apply",path),(2,dict(status="rejected",code="price_observation_conflict")))
        self.assertEqual(self.sql("SELECT next_index FROM edge_price_progress"),[(1,)])
        self.assertEqual(self.invoke("apply",path)[0],2)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_observation"),[(2,)])
        review=price_file(path.read_bytes(),SCOPE)
        self.assertEqual(len(review.observations),2)


if __name__=="__main__":
    unittest.main()
