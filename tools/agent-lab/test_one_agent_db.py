"""One laboratory agent DB: technical flow, Windows diagnostics, Edge, KPI fixture."""
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from collector_bridge import LocalDiagnostics
from edge import edge_import
from kpi import kpi_lab
from pipeline_store import Store
from test_pipeline_store import sample, T

class SingleDatabase(unittest.TestCase):
    def test_isolated_tables_and_only_camera_message(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d).resolve()
            store=Store(root)
            LocalDiagnostics(store,node_code="PC-LAB").record({"kind":"system_check","boot_at":"2026-03-07T05:30:00.000Z"})
            path=root/"edge-export.json"
            path.write_text(json.dumps({"version":8,"stats":{"http":{},"transitions":{}},"events":[{
                "at":"2026-03-07T06:00:00.000Z","area":"выдача","kind":"ui","signal":"сообщение о выдаче",
                "page":"00000000-0000-4000-8000-000000000101","tab":"00000000-0000-4000-8000-000000000201",
                "eventId":"00000000-0000-4000-8000-000000000001","sequence":1,"visible":True
            }]}))
            with store.connect() as db:
                edge_import.prepare(db)
                kpi_lab.prepare(db)
                self.assertEqual(edge_import.import_file(db,"lab-edge",path)["inserted"],1)
                kpi_lab.record_fact(db,source=kpi_lab.SOURCE,point="lab-point",profile="lab-edge",
                                   fact_id="lab-fact",revision=1,at=datetime.fromtimestamp(T/1000,timezone.utc))
            self.assertEqual(store.record(sample("a"),T,1000)["status"],"queued")
            with Store(root).connect() as db:
                for table in ("diagnostic","boot","edge_observation","kpi_lab_fact","technical_measurement","outbox"):
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM "+table).fetchone()[0],1,table)
                self.assertEqual(db.execute("SELECT stream FROM outbox").fetchone()[0],"technical_state")
            self.assertEqual(list(root.glob("*.sqlite")),[store.path])
            self.assertFalse(kpi_lab.publication_gate()["enabled"])

if __name__=="__main__":
    unittest.main()
