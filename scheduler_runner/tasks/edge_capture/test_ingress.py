import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from .ingress import Scope, Rejected, from_export, from_live, summarize

HERE=Path(__file__).resolve().parents[3]
FIX=HERE/"docs"/"edge-sqlite"/"fixtures"
SCOPE=Scope("agent","point","profile")


class IngressTests(unittest.TestCase):
    def load(self,name):
        return json.loads((FIX/name).read_bytes())

    def vector(self,name):
        return from_export((FIX/name).read_bytes(),SCOPE)

    def test_file_variants_moscow_and_privacy(self):
        old=self.vector("v10.json")
        manual=self.vector("v11-manual.json")
        daily=self.vector("v11-daily.json")
        self.assertEqual(manual.rows,daily.rows)
        self.assertNotEqual(manual.batch_id,daily.batch_id)
        self.assertEqual(summarize(manual),{"snapshot":1,"snapshot-batch":1,"diagnostic":1,"duplicates":0})
        self.assertIn(b'"unknown"',old.rows[1].data)
        self.assertEqual(old.rows[1].key,manual.rows[1].key)
        self.assertEqual([r.day for r in self.vector("v11-multiday.json").rows][-1],"2026-12-21")
        self.assertNotIn(b"10001",manual.rows[1].data)
        self.assertNotIn(b"price",manual.rows[1].data)

    def test_exporter_build_is_not_event_build_or_row_identity(self):
        for name in ("v11-manual.json", "v11-daily.json"):
            doc = self.load(name)
            builds = [None, "0.10.1", "0.11.0"]
            upgraded = dict(doc, exporterBuild="0.11.0", eventBuilds=builds)
            result = from_export(json.dumps(upgraded).encode(), SCOPE)
            self.assertEqual(result.rows, self.vector(name).rows)
            for broken in (dict(upgraded, exporterBuild="x/0.11.0"),
                           dict(upgraded, eventBuilds=["0.11.0"]),
                           dict(upgraded, eventBuilds=[None, {}, "0.11.0"]),
                           dict(upgraded, version=10)):
                with self.assertRaisesRegex(Rejected, "invalid_export_provenance"):
                    from_export(json.dumps(broken).encode(), SCOPE)
            upgraded.pop("eventBuilds")
            with self.assertRaisesRegex(Rejected, "invalid_export_provenance"):
                from_export(json.dumps(upgraded).encode(), SCOPE)

    def test_live_and_file_use_same_privacy_keys(self):
        doc=self.load("v11-manual.json")
        snap=doc["events"][1]
        issues=snap.pop("snapshot")["issues"]
        snap["issues"]=issues
        live={"ingressVersion":1,"batchId":"00000000-0000-4000-8000-000000000010","events":doc["events"]}
        self.assertEqual(from_live(json.dumps(live).encode(),SCOPE).rows,self.vector("v11-manual.json").rows)

    def test_conflict_duplicate_date_and_input_guards(self):
        doc=self.load("v11-daily.json")
        doc["events"].append(dict(doc["events"][0]))
        self.assertEqual(from_export(json.dumps(doc).encode(),SCOPE).duplicates,1)
        doc["events"][-1]["status"]=500
        with self.assertRaisesRegex(Rejected,"row_conflict"):
            from_export(json.dumps(doc).encode(),SCOPE)
        doc["events"][-1].pop("sequence")
        with self.assertRaisesRegex(Rejected,"ambiguous"):
            from_export(json.dumps(doc).encode(),SCOPE)
        with self.assertRaisesRegex(Rejected,"duplicate_json_key"):
            from_export(b'{"version":10,"version":11}',SCOPE)
        with self.assertRaisesRegex(Rejected,"size_limit"):
            from_live(b"x"*(129*1024),SCOPE)
        doc=self.load("v11-daily.json")
        for field,value,error in [("day","2026-12-19","date_mismatch"),("version",7,"unsupported_export_version"),
                                  ("profile","forged","unsupported_fields")]:
            with self.assertRaisesRegex(Rejected,error):
                from_export(json.dumps(dict(doc,**{field:value})).encode(),SCOPE)
        with self.assertRaisesRegex(Rejected,"bad_scope"):
            Scope("a","b","../etc")

    def test_legacy_error_and_browser_wire_metadata(self):
        doc=self.load("v10.json")
        doc["events"][0]["completedAt"] += .25
        row=dict(doc["events"][0],kind="snapshot-error",sequence=2)
        for k in ("method","status","completedAt"):
            row.pop(k)
        schema=dict(row,kind="schema",sequence=3,result="large",fields=[],paths=[])
        timing=dict(row,kind="timing",sequence=4,status=None,durationMs=10,encodedBytes=1,decodedBytes=2)
        doc["events"] += [row,schema,timing,dict(row,sequence=5,count=2)]
        batch=from_export(json.dumps(doc).encode(),SCOPE)
        self.assertIn(b'"unknown"',batch.rows[-4].data)
        self.assertIn(b'"unknown"',batch.rows[-1].data)

    def test_user_entry_point_never_creates_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            result=subprocess.run([sys.executable,"-m","scheduler_runner.tasks.edge_capture.check_export",
                       "--agent","agent","--point","point","--profile","profile",str(FIX/"v11-daily.json")],
                       capture_output=True,text=True,cwd=HERE,check=True)
            self.assertEqual(json.loads(result.stdout)["status"],"dry-run")
            self.assertEqual(list(Path(tmp).iterdir()),[])


if __name__=="__main__":
    unittest.main()
