"""One Linux synthetic chain; price never enters a network/outbox."""
from datetime import datetime, timezone
import json
import subprocess
import sys
import time
import unittest

from . import test_price_store
from .outgoing import SummaryStore
from . import test_store
from .test_price_preview import MAPS, MID, ENTITY
from .test_price_model import FIX
from ..cameras.camera_sqlite_store import CameraStore
from ..cameras.camera_contract import CameraFact,V1
from ..reports.tests import test_kpi_sqlite_store as kpi

SCOPE=test_price_store.SCOPE
REPO=FIX.parents[2]


class FullPriceAcceptance(unittest.TestCase):
    setUp=test_price_store.PriceStoreTests.setUp
    sql=test_price_store.PriceStoreTests.sql
    seed=test_price_store.PriceStoreTests.seed
    v4=test_price_store.PriceStoreTests.v4
    cli=test_price_store.PriceStoreTests.cli
    edge=test_price_store.PriceStoreTests.edge

    def test_synthetic_capture_to_sqlite_and_preview_without_egress(self):
        agent=self.v4()
        kw=dict(state_root=self.root,mode="test",agent_code=SCOPE.agent)
        writer=kpi.KPIStore(self.path,profile=kpi.load_profile(kpi.V1),**kw)
        writer.record(kpi.BASE)
        camera=CameraStore(self.path,profile=V1,refresh_ms=1000,**kw)
        camera.record(CameraFact(SCOPE.agent,"pvz","camera","local_archive",True,"good","fresh",
                      "2026-12-20T08:01:00.000Z","2026-12-20T08:02:00.000Z"),now_ms=time.time_ns()//1_000_000)
        baseline=test_store.live_batch()
        self.edge().commit(baseline)
        diag=SummaryStore(self.path,state_root=self.root,mode="test",scope=SCOPE)
        diag.build("2026-12-20","orders",test_price_store.old.load_profile(test_store.FIX/"profile-v1.json"),
                   now=datetime(2026,12,22,tzinfo=timezone.utc))
        outbound=self.sql("SELECT * FROM outbox ORDER BY message_id")
        self.assertEqual(len(outbound),3)
        result=self.cli("migrate-v5","--backup",self.root/"v4.sqlite")
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        config=self.root/"native.json"
        config.write_text(json.dumps(dict(mode="test",origin="chrome-extension://"+"a"*32+"/",
                                    db=str(self.path),stateRoot=str(self.root),agent=SCOPE.agent,
                                    point=SCOPE.point,profile=SCOPE.profile)))
        child=subprocess.run(["node",str(REPO/"tools/edge-turnover/test-price-native-chain.mjs"),sys.executable,
                              str(config),str(self.root)],cwd=REPO,timeout=20,capture_output=True,text=True)
        self.assertEqual(child.returncode,0,child.stdout+child.stderr)
        self.assertEqual(json.loads(child.stdout),dict(extracted=True,oldExportShape=True,lostAckReplay=True,receiptStable=True,
                                                      stoppedWithDeferred=True,recoveredAfterRestart=True))
        before=self.sql("SELECT * FROM edge_price_observation")
        self.assertEqual(len(before),1)
        for version in (10,11):
            command=[sys.executable,"-m","scheduler_runner.tasks.edge_capture.price_import","--agent",SCOPE.agent,
                     "--point",SCOPE.point,"--profile",SCOPE.profile,"apply","--mode","test",
                     "--db",str(self.path),"--state-root",str(self.root),str(self.root/f"archive-v{version}.json")]
            accepted=subprocess.run(command,cwd=REPO,timeout=10,capture_output=True,text=True,check=True)
            self.assertEqual(json.loads(accepted.stdout)["duplicates"],1)
        self.assertEqual(self.sql("SELECT * FROM edge_price_observation"),before)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_price_provenance"),[(3,)])
        results=[]
        for profile in MAPS:
            command=[sys.executable,"-m","scheduler_runner.tasks.edge_capture.price_preview","--synthetic",
                     "--agent",SCOPE.agent,"--point",SCOPE.point,"--profile",SCOPE.profile,"--component","1",
                     "--map",str(profile),"--allowed-map",str(MAPS[0]),"--allowed-map",str(MAPS[1]),
                     "--observation",str(self.root/"selected.json"),"--message-id",MID,"--entity-id",ENTITY]
            answer=subprocess.run(command,cwd=REPO,timeout=10,capture_output=True,text=True,check=True)
            results.append(json.loads(answer.stdout)["message"])
        self.assertEqual(results[0]["payload"]["amountMinor"],1501)
        self.assertEqual(results[1]["payload"]["money"]["minor"],1501)
        self.assertEqual(results[0]["entityKey"],results[1]["entityKey"])
        self.assertEqual(self.sql("SELECT * FROM outbox ORDER BY message_id"),outbound)
        self.assertEqual(self.sql("SELECT count(*) FROM edge_ingress_receipt"),[(3,)])


if __name__=="__main__":
    unittest.main()
